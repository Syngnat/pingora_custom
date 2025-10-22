// Copyright 2025 Cloudflare, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.


/**
 * @file main.rs
 * @brief 一个基于 Pingora 框架的简单负载均衡代理服务器。
 *
 * 该服务器监听在 8001 端口，并根据请求的 URL 路径将流量转发到不同的后端服务：
 * - 路径以 `/api` 开头的请求，将被转发到 `http://localhost:8080`。
 * - 所有其他请求，将被转发到 `http://192.168.1.111:80`。
 *   - 对于 `/agent` 的请求，在转发前会剥离 `/agent` 前缀。
 *
 * 同时，它还启动一个普罗米修斯指标服务，监听在 6192 端口，用于监控请求总数。
 */


// --- 依赖项导入 ---
// 从外部库（crate）中引入需要使用的模块、结构体或 trait。

/** `async_trait` 宏，它允许我们在 trait 中定义异步函数。 */
use async_trait::async_trait;
/** `clap::Parser` trait，它提供了命令行参数解析的功能，比如 `Opt::parse()`。 */
use clap::Parser;
/** `log::info!` 宏，用于打印 INFO 级别的日志。 */
use log::info;
/** `prometheus::register_int_counter` 函数，用于创建一个新的普罗米修斯整数计数器指标。 */
use prometheus::register_int_counter;

/** `pingora_core` 库中与服务器配置和核心功能相关的模块。 */
use pingora_core::server::configuration::Opt; // 用于解析命令行参数的结构体。
use pingora_core::server::Server; // Pingora 服务器的主结构体。
use pingora_core::upstreams::peer::HttpPeer; // 代表一个后端（上游）服务器。
use pingora_core::Result; // Pingora 自定义的 Result 类型。

/** `pingora_http` 库中与 HTTP 协议相关的模块。 */
use pingora_http::ResponseHeader; // 代表一个 HTTP 响应头。

/** `pingora-proxy` 库中用于构建代理服务的核心 trait 和结构体。 */
use pingora_proxy::{ProxyHttp, Session}; // `ProxyHttp` 是实现代理逻辑必须的 trait，`Session` 代表一个完整的 HTTP 请求-响应会话。


/**
 * @struct LB
 * @brief 定义我们自己的负载均衡（Load Balancer）服务。
 *
 * 这个结构体是实现代理逻辑的核心，它将实现 `ProxyHttp` trait。
 * 它可以包含服务自身的状态，比如这里的 `req_metric`，用于监控。
 */
pub struct LB {
    /**
     * @field req_metric: 用于普罗米修斯监控的请求计数器。
     * 每次处理一个请求，我们就会把这个计数器加一。
     */
    req_metric: prometheus::IntCounter,
}

/**
 * @impl ProxyHttp for LB
 * @brief 为我们的 LB 结构体实现 Pingora 的核心代理 Trait `ProxyHttp`。
 *
 * `#[async_trait]` 宏允许我们在这个 trait 中使用 `async fn`。
 */
#[async_trait]
impl ProxyHttp for LB {
    /**
     * @typedef CTX
     * @brief 定义每个请求的上下文（Context）类型。
     *
     * 它允许我们在一个请求的不同处理阶段（如请求过滤、上游选择、响应过滤）之间传递数据。
     * 在这个例子中，我们不需要传递任何数据，所以使用空元组 `()` 作为占位符。
     */
    type CTX = ();

    /**
     * @fn new_ctx
     * @brief 创建一个新地请求上下文。
     *
     * 这个回调函数在每个新请求开始时被调用。
     * @return Self::CTX - 返回一个新创建的上下文实例。
     */
    fn new_ctx(&self) -> Self::CTX {
        () // 返回一个空元组实例，因为我们的上下文类型是 `()`。
    }

    /**
     * @fn upstream_peer
     * @brief 选择一个后端（上游）服务器来转发请求。
     *
     * 这是 `ProxyHttp` trait 中最重要的回调函数。它的核心职责是：对于每一个进来的请求，
     * 根据请求的特征（如路径、头部等）来决定应该将它转发到哪个后端服务器。
     *
     * @param self - 对我们 LB 服务实例的引用。
     * @param session - 代表了客户端的整个 HTTP 会话，我们可以从这里获取请求信息。
     * @param _ctx - 我们为此请求创建的上下文（在这里是 `()`）。
     * @return Result<Box<HttpPeer>> - 一个 `Result`，如果成功，它包含一个 `HttpPeer`。
     *         `HttpPeer` 封装了后端服务器的地址、端口以及连接方式（HTTP 或 HTTPS）。
     */
    async fn upstream_peer(
        &self,
        session: &mut Session,
        _ctx: &mut Self::CTX,
    ) -> Result<Box<HttpPeer>> {
        // 从会话中获取完整的请求头。
        let req_header = session.req_header();
        // 从请求头中解析出 URI，并获取其路径部分，例如 "/v1/users"。
        let path = req_header.uri.path();

        // --- 核心路由逻辑 ---
        // 使用 if-else 结构来根据请求路径实现路由分发。
        let (addr, sni) = if path.starts_with("/api") || path.starts_with("/b.html") {
            // 如果请求路径以 "/api" 开头...
            // ...则将请求路由到 IP 地址为 "127.0.0.1"（即 localhost），端口为 8080 的服务器。
            (("127.0.0.1", 8080), "localhost".to_string())
        } else {
            // 对于所有其他不匹配的路径...
            // ...默认将请求路由到 IP 地址为 "192.168.1.111"，端口为 80 的服务器。
            (("192.168.1.111", 80), "192.168.1.111".to_string())
        };

        // 使用 `info!` 宏打印一条日志，方便调试，记录我们选择的后端地址和当前请求的路径。
        info!("请求路径 {path}，正在连接: {addr:?}");

        // 创建一个新的 `HttpPeer` 实例，它代表了我们要连接的后端服务器。
        let peer = Box::new(HttpPeer::new(addr, false, sni));

        // 将创建好的 `peer` 包装在 `Ok` 中返回，表示选择后端服务器成功。
        Ok(peer)
    }

    /**
     * @fn upstream_request_filter
     * @brief 在将请求发送到后端服务器之前，修改请求本身。
     *
     * 这个回调函数在 Pingora 选定后端服务器之后，但在实际发送请求之前被调用。
     * 这是修改请求（例如路径、头部）的理想位置。
     *
     * @param _session - 当前的 HTTP 会话。
     * @param upstream_request - 即将发送到后端服务器的请求，可以被修改。
     * @param _ctx - 请求上下文。
     * @return Result<()> - 返回 `Ok(())` 表示成功。
     */
    async fn upstream_request_filter(
        &self,
        session: &mut Session,
        upstream_request: &mut pingora_http::RequestHeader,
        _ctx: &mut Self::CTX,
    ) -> Result<()>
    where
        Self::CTX: Send + Sync,
    {
        // 尝试从客户端请求头中获取 Host，用于构造 X-Forwarded-Host
        let mut forwarded_host: Option<String> = None;

        // 尝试来自 Host 头部
        if let Some(host_header) = session.req_header().headers.get("host") {
            if let Ok(h) = host_header.to_str() {
                forwarded_host = Some(h.to_string());
            }
        }

        // 如果 Host 头不可用，尝试从请求的 URI 获取主机
        if forwarded_host.is_none() {
            // 注意：以下调用链的具体 API 可能因版本而异，保守起见做一个兼容处理
            if let Some(uri_host) = session.req_header().uri.host() {
                forwarded_host = Some(uri_host.to_string());
            }
        }

        if let Some(host) = forwarded_host {
            // 将 X-Forwarded-Host 头部添加到转发的请求中
            let _ = upstream_request.insert_header("X-Forwarded-Host", host);
        }

        // 如果下游请求路径以 /agent 开头，则在转发到上游前剥离该前缀
        // 注意：需要同时正确处理包含查询串的情况，例如 /agent?x=1
        let raw = upstream_request.raw_path(); // 包含 path 和可选 query 的原始字节
        const PREFIX: &str = "/agent";
        if raw.starts_with(PREFIX.as_bytes()) {
            let mut new_raw: Vec<u8> = raw[PREFIX.len()..].to_vec();
            // 确保生成的 path_and_query 合法：必须以 '/' 开头，除非为空或以 '?' 开头
            if new_raw.is_empty() {
                new_raw.extend_from_slice(b"/");
            } else if new_raw[0] == b'?' {
                // 形如 "/agent?x=1" -> "/?x=1"
                let mut tmp = Vec::with_capacity(new_raw.len() + 1);
                tmp.push(b'/');
                tmp.extend_from_slice(&new_raw);
                new_raw = tmp;
            }
            // 更新上游请求的原始路径
            if let Err(e) = upstream_request.set_raw_path(&new_raw) {
                // 记录一条日志用于调试，但不中断请求
                info!("剥离 /agent 前缀时设置路径失败: {:?}", e);
            } else {
                info!("已剥离 /agent 前缀，转发路径: {}", String::from_utf8_lossy(&new_raw));
            }
        }

        Ok(())
    }

    /**
     * @fn response_filter
     * @brief 在将响应转发给客户端之前修改响应头。
     *
     * 这个回调函数在 Pingora 从后端服务器收到响应头之后，但在将响应转发给客户端之前被调用。
     *
     * @param _session - 当前的 HTTP 会话。
     * @param upstream_response - 从后端服务器收到的响应头，可以被修改。
     * @param _ctx - 请求上下文。
     * @return Result<()> - 返回 `Ok(())` 表示成功。
     */
    async fn response_filter(
        &self,
        _session: &mut Session,
        upstream_response: &mut ResponseHeader,
        _ctx: &mut Self::CTX,
    ) -> Result<()>
    where
        Self::CTX: Send + Sync,
    {
        // 使用 `insert_header` 在响应头中插入或更新 `Server` 字段。
        // 这会告诉客户端，响应是由我们的 `pingora-lb` 服务处理的。
        upstream_response
            .insert_header("Server", "pingora-lb")
            .unwrap(); // 在这里是安全的，因为插入一个有效的头通常不会失败。
        
        // 移除 `alt-svc` (Alternative-Service) 头部。
        // 这个头部通常用于广告 HTTP/3 支持，但我们这个简单的代理并不支持，移除它可以避免客户端混淆。
        upstream_response.remove_header("alt-svc");

        // 返回 `Ok(())` 表示响应头修改成功。
        Ok(())
    }

    /**
     * @fn logging
     * @brief 在请求处理结束时记录日志和指标。
     *
     * 无论请求成功还是失败，这个回调函数都会在整个请求-响应周期结束时被调用。
     *
     * @param session - 当前的 HTTP 会话。
     * @param _e - 如果请求处理过程中发生错误，这里会包含错误信息。
     * @param ctx - 请求上下文。
     */
    async fn logging(
        &self,
        session: &mut Session,
        _e: Option<&pingora_core::Error>,
        ctx: &mut Self::CTX,
    ) {
        // 从会话中获取最终写入到客户端的响应信息。
        let response_code = session
            .response_written()
            // `response_written()` 返回一个 `Option`，如果还没有写入响应，则为 `None`。
            // `map_or` 提供了一个处理 `Option` 的简洁方式：
            // 如果是 `Some(resp)`，则执行闭包 `|resp| resp.status.as_u16()` 获取状态码。
            // 如果是 `None`，则返回默认值 `0`。
            .map_or(0, |resp| resp.status.as_u16());

        // 打印一条最终的日志，包含请求的摘要信息（如方法、路径、主机）和最终的响应状态码。
        // `self.request_summary()` 是 `ProxyHttp` trait 提供的一个辅助方法。
        info!(
            "{} 响应码: {response_code}",
            self.request_summary(session, ctx)
        );

        // 将我们的普罗米修斯请求计数器加一。
        self.req_metric.inc();
    }
}


/**
 * @fn main
 * @brief 程序主函数，整个服务的入口点。
 */
fn main() {
    // 初始化 `env_logger`。
    // 这允许我们通过设置环境变量 `RUST_LOG` (例如 `RUST_LOG=INFO`) 来控制日志的级别。
    env_logger::init();

    // 解析命令行参数，例如 `--daemon`, `--upgrade`, `--pidfile` 等。
    // `Opt` 结构体由 `pingora-core` 提供，并使用 `clap` 进行解析。
    // `::parse()` 函数是由我们之前 `use clap::Parser;` 引入的 trait 提供的。
    let opt = Opt::parse();

    // 创建一个新的 `Server` 实例。
    // `Server` 是 Pingora 服务的核心，它管理着线程、服务和生命周期。
    // `Some(opt)` 将解析出的命令行参数传递给服务器。
    // `.unwrap()` 会在 `Server::new` 失败时使程序崩溃（panic）。
    let mut my_server = Server::new(Some(opt)).unwrap();

    // `bootstrap()` 方法会初始化服务器的运行时环境，比如启动 Tokio 的多线程运行时。
    my_server.bootstrap();


    // @section 服务定义与注册
    // 在这里我们定义并注册所有需要运行的服务。

    // 1. 创建我们的核心代理服务。
    // `http_proxy_service` 是一个辅助函数，它将我们的 `LB` 逻辑包装成一个 Pingora `Service`。
    let mut my_proxy = pingora_proxy::http_proxy_service(
        &my_server.configuration, // 传入服务器的配置。
        LB { // 传入我们 `LB` 结构体的一个实例。
            // 初始化普罗米修斯计数器。
            req_metric: register_int_counter!("req_counter", "Number of requests").unwrap(),
        },
    );

    // 将我们的代理服务绑定到一个 TCP 监听地址和端口。
    my_proxy.add_tcp("0.0.0.0:8001"); // "0.0.0.0:8001" 表示监听在所有网络接口的 8001 端口上。

    // 将配置好的代理服务添加到服务器中，让服务器来管理它的生命周期。
    my_server.add_service(my_proxy);


    // 2. 创建一个用于暴露普罗米修斯指标的 HTTP 服务。
    let mut prometheus_service_http =
        pingora_core::services::listening::Service::prometheus_http_service();

    // 将这个指标服务绑定到 "127.0.0.1:6192"。
    prometheus_service_http.add_tcp("127.0.0.1:6192"); // 这意味着你只能从本机通过 `curl http://127.0.0.1:6192/` 来访问指标。

    // 同样，将这个服务添加到服务器中。
    my_server.add_service(prometheus_service_http);


    // @section 启动服务器

    // `run_forever()` 是一个阻塞调用，它会启动所有已注册的服务，并使服务器一直运行，
    // 直到收到一个关闭信号（例如 Ctrl+C）。
    my_server.run_forever();
}
