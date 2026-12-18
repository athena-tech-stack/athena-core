//! SPA static hosting for the Rust edge.
//!
//! Hosting is active only when `ATHENA_STATIC_DIR` exists. Exact files are
//! served directly, browser navigations fall back to `index.html`, and missing
//! `/assets/*` and crawler-file paths remain 404s. When the static dir is absent
//! (dev — Vite serves the SPA), non-API paths return 404.

use axum::{
    body::Body,
    http::{header, HeaderValue, Method, Request, Response, StatusCode},
    response::IntoResponse,
};
use serde::Deserialize;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tower::ServiceExt;
use tower_http::services::{ServeDir, ServeFile};

const BLOG_INDEX_TTL: Duration = Duration::from_secs(60);
const BLOG_INDEX_RETRY: Duration = Duration::from_secs(10);
const BLOG_INDEX_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, Deserialize)]
struct BlogIndex {
    #[serde(default)]
    posts: Vec<BlogPostMeta>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct BlogPostMeta {
    slug: String,
    title: String,
    #[serde(default)]
    summary: String,
    #[serde(default)]
    og_image: Option<String>,
    #[serde(default = "default_published")]
    published: bool,
}

fn default_published() -> bool {
    true
}

#[derive(Debug)]
struct CachedBlogIndex {
    refresh_at: Instant,
    posts: Vec<BlogPostMeta>,
}

#[derive(Debug)]
struct BlogMetaCache {
    public_origin: String,
    index_url: String,
    client: reqwest::Client,
    cache: Mutex<CachedBlogIndex>,
}

impl BlogMetaCache {
    fn new(public_origin: String, index_url: String) -> Self {
        Self {
            public_origin: public_origin.trim_end_matches('/').to_owned(),
            index_url,
            client: reqwest::Client::new(),
            cache: Mutex::new(CachedBlogIndex {
                refresh_at: Instant::now(),
                posts: Vec::new(),
            }),
        }
    }

    async fn posts(&self) -> Vec<BlogPostMeta> {
        let mut cache = self.cache.lock().await;
        if Instant::now() >= cache.refresh_at {
            let response = self
                .client
                .get(&self.index_url)
                .timeout(BLOG_INDEX_TIMEOUT)
                .send()
                .await;
            let index = match response.and_then(reqwest::Response::error_for_status) {
                Ok(response) => response.json::<BlogIndex>().await.ok(),
                Err(_) => None,
            };
            if let Some(index) = index {
                cache.posts = index.posts;
                cache.refresh_at = Instant::now() + BLOG_INDEX_TTL;
            } else {
                cache.refresh_at = Instant::now() + BLOG_INDEX_RETRY;
            }
        }
        cache.posts.clone()
    }
}

#[derive(Debug, Clone)]
pub struct Spa {
    root: Option<PathBuf>,
    blog_meta: Option<Arc<BlogMetaCache>>,
}

impl Spa {
    pub fn new(root: PathBuf) -> Self {
        if root.is_dir() {
            tracing::info!(root = %root.display(), "serving static files");
            Self {
                root: Some(root),
                blog_meta: None,
            }
        } else {
            Self {
                root: None,
                blog_meta: None,
            }
        }
    }

    pub fn with_public_origin(root: PathBuf, public_origin: String) -> Self {
        let mut spa = Self::new(root);
        if spa.root.is_some() && !public_origin.trim().is_empty() {
            let trimmed = public_origin.trim_end_matches('/').to_owned();
            let index_url = format!("{trimmed}/media/blog/index.json");
            spa.blog_meta = Some(Arc::new(BlogMetaCache::new(trimmed, index_url)));
        }
        spa
    }

    #[cfg(test)]
    fn with_blog_posts_for_test(
        root: PathBuf,
        public_origin: String,
        posts: Vec<BlogPostMeta>,
    ) -> Self {
        let mut spa = Self::new(root);
        if spa.root.is_some() {
            let trimmed = public_origin.trim_end_matches('/').to_owned();
            let index_url = format!("{trimmed}/media/blog/index.json");
            let cache = BlogMetaCache {
                public_origin: trimmed,
                index_url,
                client: reqwest::Client::new(),
                cache: Mutex::new(CachedBlogIndex {
                    refresh_at: Instant::now() + BLOG_INDEX_TTL,
                    posts,
                }),
            };
            spa.blog_meta = Some(Arc::new(cache));
        }
        spa
    }

    pub fn disabled() -> Self {
        Self {
            root: None,
            blog_meta: None,
        }
    }

    pub async fn respond(&self, req: Request<Body>) -> Response<Body> {
        let Some(root) = &self.root else {
            return not_found();
        };

        let path = req.uri().path().to_owned();
        let blog_route = parse_blog_route(&path).map(|slug| slug.map(str::to_owned));
        if let Some(blog_slug) = blog_route {
            if accepts_blog_html(&req) {
                let is_head = *req.method() == Method::HEAD;
                if let Some(response) = self
                    .respond_blog_html(root, is_head, blog_slug.as_deref())
                    .await
                {
                    return response;
                }
            }
        }

        let is_asset = path == "/assets" || path.starts_with("/assets/");
        let is_navigation = !is_asset
            && !matches!(path.as_str(), "/robots.txt" | "/sitemap.xml")
            && accepts_html_navigation(&req);
        let result = if is_navigation {
            ServeDir::new(root)
                .fallback(ServeFile::new(root.join("index.html")))
                .oneshot(req)
                .await
        } else {
            ServeDir::new(root).oneshot(req).await
        };

        match result {
            Ok(response) => {
                let mut response = response.map(Body::new);
                apply_cache_policy(&mut response, is_asset);
                if !is_asset {
                    response
                        .headers_mut()
                        .append(header::VARY, HeaderValue::from_static("Accept"));
                }
                response
            }
            Err(error) => {
                tracing::error!(%error, "static file serving failed");
                crate::ApplicationError::known_internal("static file serving failed")
                    .into_response()
            }
        }
    }

    async fn respond_blog_html(
        &self,
        root: &std::path::Path,
        is_head: bool,
        slug: Option<&str>,
    ) -> Option<Response<Body>> {
        let index_html = tokio::fs::read_to_string(root.join("index.html"))
            .await
            .ok()?;
        let html = if let Some(cache) = &self.blog_meta {
            let meta = match slug {
                Some(slug) => {
                    let posts = cache.posts().await;
                    posts
                        .into_iter()
                        .find(|post| post.published && post.slug == slug)
                        .map(|post| PageMeta {
                            title: format!("{} — AthenaLabs", post.title),
                            og_title: post.title,
                            description: post.summary,
                            url: format!("{}/blog/{slug}", cache.public_origin),
                            og_type: "article",
                            image: post
                                .og_image
                                .map(|img| absolute_url(&cache.public_origin, &img)),
                        })
                }
                None => Some(PageMeta {
                    title: "Blog — AthenaLabs".to_owned(),
                    og_title: "AthenaLabs Blog".to_owned(),
                    description:
                        "Research workflows, architecture notes, and memos from AthenaLabs."
                            .to_owned(),
                    url: format!("{}/blog", cache.public_origin),
                    og_type: "website",
                    image: None,
                }),
            };
            match meta {
                Some(meta) => inject_page_meta(&index_html, &meta),
                None => index_html,
            }
        } else {
            index_html
        };

        let body = if is_head {
            Body::empty()
        } else {
            Body::from(html)
        };
        let mut response = Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "text/html; charset=utf-8")
            .header(header::CACHE_CONTROL, "no-cache")
            .header(header::VARY, "Accept")
            .body(body)
            .ok()?;
        if is_head {
            response.headers_mut().remove(header::CONTENT_LENGTH);
        }
        Some(response)
    }
}

struct PageMeta {
    title: String,
    og_title: String,
    description: String,
    url: String,
    og_type: &'static str,
    image: Option<String>,
}

fn parse_blog_route(path: &str) -> Option<Option<&str>> {
    if path == "/blog" || path == "/blog/" {
        return Some(None);
    }
    let rest = path.strip_prefix("/blog/")?;
    let slug = rest.strip_suffix('/').unwrap_or(rest);
    if slug.is_empty() || slug.contains('/') || slug.contains('.') {
        return None;
    }
    Some(Some(slug))
}

/// Social link crawlers (X/Twitterbot, Slackbot, Discordbot) frequently send
/// `Accept: */*` or omit `Accept` altogether when fetching preview cards.
fn accepts_blog_html(req: &Request<Body>) -> bool {
    if !matches!(*req.method(), Method::GET | Method::HEAD) {
        return false;
    }
    match req
        .headers()
        .get(header::ACCEPT)
        .and_then(|value| value.to_str().ok())
    {
        None => true,
        Some(accept) => accepts_html(accept) || accepts_wildcard(accept),
    }
}

fn accepts_wildcard(value: &str) -> bool {
    value.split(',').any(|media_range| {
        let mut parts = media_range.split(';');
        if !parts
            .next()
            .is_some_and(|media_type| media_type.trim() == "*/*")
        {
            return false;
        }
        let quality = parts.find_map(|parameter| {
            let (name, value) = parameter.trim().split_once('=')?;
            name.trim()
                .eq_ignore_ascii_case("q")
                .then(|| value.trim().parse::<f32>().ok())
                .flatten()
        });
        quality.map_or(true, |quality| quality > 0.0)
    })
}

fn absolute_url(origin: &str, path_or_url: &str) -> String {
    if path_or_url.starts_with("http://") || path_or_url.starts_with("https://") {
        path_or_url.to_owned()
    } else if path_or_url.starts_with('/') {
        format!("{origin}{path_or_url}")
    } else {
        format!("{origin}/{path_or_url}")
    }
}

fn escape_html_attr(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            _ => out.push(ch),
        }
    }
    out
}

fn inject_page_meta(html: &str, meta: &PageMeta) -> String {
    let title = escape_html_attr(&meta.title);
    let og_title = escape_html_attr(&meta.og_title);
    let desc = escape_html_attr(&meta.description);
    let url = escape_html_attr(&meta.url);
    let twitter_card = if meta.image.is_some() {
        "summary_large_image"
    } else {
        "summary"
    };

    let mut tags = format!(
        "<meta name=\"description\" content=\"{desc}\" />\n\
         <meta property=\"og:site_name\" content=\"AthenaLabs\" />\n\
         <meta property=\"og:type\" content=\"{}\" />\n\
         <meta property=\"og:title\" content=\"{og_title}\" />\n\
         <meta property=\"og:description\" content=\"{desc}\" />\n\
         <meta property=\"og:url\" content=\"{url}\" />\n\
         <meta name=\"twitter:card\" content=\"{twitter_card}\" />\n\
         <meta name=\"twitter:title\" content=\"{og_title}\" />\n\
         <meta name=\"twitter:description\" content=\"{desc}\" />\n",
        meta.og_type
    );
    if let Some(image) = &meta.image {
        let escaped_image = escape_html_attr(image);
        tags.push_str(&format!(
            "<meta property=\"og:image\" content=\"{escaped_image}\" />\n\
             <meta name=\"twitter:image\" content=\"{escaped_image}\" />\n"
        ));
    }

    let with_title = if let (Some(start), Some(end)) = (html.find("<title>"), html.find("</title>"))
    {
        if start < end {
            format!(
                "{}<title>{title}</title>{}",
                &html[..start],
                &html[end + 8..]
            )
        } else {
            html.to_owned()
        }
    } else {
        html.to_owned()
    };

    if let Some(head_close) = with_title.find("</head>") {
        format!(
            "{}{tags}{}",
            &with_title[..head_close],
            &with_title[head_close..]
        )
    } else {
        with_title
    }
}

fn accepts_html_navigation(req: &Request<Body>) -> bool {
    matches!(*req.method(), Method::GET | Method::HEAD)
        && req
            .headers()
            .get(header::ACCEPT)
            .and_then(|value| value.to_str().ok())
            .is_some_and(accepts_html)
}

fn accepts_html(value: &str) -> bool {
    value.split(',').any(|media_range| {
        let mut parts = media_range.split(';');
        if !parts
            .next()
            .is_some_and(|media_type| media_type.trim().eq_ignore_ascii_case("text/html"))
        {
            return false;
        }

        let quality = parts.find_map(|parameter| {
            let (name, value) = parameter.trim().split_once('=')?;
            name.trim()
                .eq_ignore_ascii_case("q")
                .then(|| value.trim().parse::<f32>().ok())
                .flatten()
        });
        quality.map_or(true, |quality| quality > 0.0)
    })
}

fn apply_cache_policy(response: &mut Response<Body>, is_asset: bool) {
    let cache_control = if is_asset && response.status().is_success() {
        Some(HeaderValue::from_static(
            "public, max-age=31536000, immutable",
        ))
    } else if !is_asset {
        Some(HeaderValue::from_static("no-cache"))
    } else {
        None
    };

    if let Some(cache_control) = cache_control {
        response
            .headers_mut()
            .insert(header::CACHE_CONTROL, cache_control);
    }
}

fn not_found() -> Response<Body> {
    crate::ApplicationError::known_missing("route_not_found", "Not Found").into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::StatusCode;
    use std::fs;

    #[tokio::test]
    async fn blog_index_shares_refreshes_and_retains_posts_during_retry() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let calls = Arc::new(AtomicUsize::new(0));
        let observed = calls.clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let router = axum::Router::new().route(
            "/",
            axum::routing::get(move || {
                let calls = observed.clone();
                async move {
                    if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                        axum::Json(serde_json::json!({"posts":[{"slug":"first","title":"First"}]}))
                            .into_response()
                    } else {
                        StatusCode::SERVICE_UNAVAILABLE.into_response()
                    }
                }
            }),
        );
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let cache = BlogMetaCache::new(String::new(), format!("http://{address}"));

        let (a, b) = tokio::join!(cache.posts(), cache.posts());
        assert_eq!((a[0].slug.as_str(), b[0].slug.as_str()), ("first", "first"));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        cache.cache.lock().await.refresh_at = Instant::now();
        let (a, b) = tokio::join!(cache.posts(), cache.posts());
        assert_eq!((a[0].slug.as_str(), b[0].slug.as_str()), ("first", "first"));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        let retry_at = cache.cache.lock().await.refresh_at;
        assert!(retry_at > Instant::now() && retry_at <= Instant::now() + BLOG_INDEX_RETRY);
        server.abort();
    }

    fn static_fixture() -> PathBuf {
        let root = std::env::temp_dir().join(format!("athena-spa-test-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(root.join("assets")).expect("mkdir");
        fs::write(root.join("index.html"), "<html>athena</html>").expect("index");
        fs::write(root.join("assets/app.js"), "console.log('athena')").expect("asset");
        fs::write(root.join("favicon.svg"), "<svg/>").expect("favicon");
        root
    }

    async fn body_string(response: Response<Body>) -> String {
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .expect("body");
        String::from_utf8_lossy(&bytes).to_string()
    }

    fn get(path: &str) -> Request<Body> {
        Request::builder()
            .uri(path)
            .body(Body::empty())
            .expect("request")
    }

    fn navigate(path: &str) -> Request<Body> {
        Request::builder()
            .uri(path)
            .header(header::ACCEPT, "text/html,application/xhtml+xml")
            .body(Body::empty())
            .expect("request")
    }

    #[tokio::test]
    async fn serves_exact_files_and_assets() {
        let spa = Spa::new(static_fixture());
        let response = spa.respond(get("/assets/app.js")).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers().get(header::CACHE_CONTROL),
            Some(&HeaderValue::from_static(
                "public, max-age=31536000, immutable"
            ))
        );
        assert_eq!(body_string(response).await, "console.log('athena')");

        let response = spa.respond(get("/favicon.svg")).await;
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn crawler_files_keep_their_content_and_types_for_browser_and_crawler_requests() {
        let root = static_fixture();
        let files = [
            ("robots.txt", "text/plain", "User-agent: *\nAllow: /\n"),
            (
                "sitemap.xml",
                "text/xml",
                "<?xml version=\"1.0\"?><urlset xmlns=\"http://www.sitemaps.org/schemas/sitemap/0.9\"/>",
            ),
        ];
        for (name, _, contents) in &files {
            fs::write(root.join(name), contents).expect("crawler file");
        }
        let spa = Spa::new(root);
        for (name, content_type, contents) in files {
            let path = format!("/{name}");
            for request in [get(&path), navigate(&path)] {
                let response = spa.respond(request).await;
                assert_eq!(response.status(), StatusCode::OK, "{path}");
                assert_eq!(
                    response.headers().get(header::CONTENT_TYPE),
                    Some(&HeaderValue::from_static(content_type)),
                    "{path}"
                );
                assert_eq!(body_string(response).await, contents, "{path}");
            }
        }
    }

    #[tokio::test]
    async fn missing_crawler_files_never_fall_back_to_html() {
        let spa = Spa::new(static_fixture());
        for path in ["/robots.txt", "/sitemap.xml"] {
            for request in [get(path), navigate(path)] {
                let response = spa.respond(request).await;
                assert_eq!(response.status(), StatusCode::NOT_FOUND, "{path}");
                assert_ne!(body_string(response).await, "<html>athena</html>", "{path}");
            }
        }
    }

    #[tokio::test]
    async fn client_routes_fall_back_to_index() {
        let spa = Spa::new(static_fixture());
        for path in ["/", "/labs/some-lab/runs", "/settings", "/docs/setup"] {
            let response = spa.respond(navigate(path)).await;
            assert_eq!(response.status(), StatusCode::OK, "{path}");
            assert_eq!(
                response.headers().get(header::CACHE_CONTROL),
                Some(&HeaderValue::from_static("no-cache")),
                "{path}"
            );
            assert_eq!(
                response.headers().get(header::VARY),
                Some(&HeaderValue::from_static("Accept")),
                "{path}"
            );
            assert_eq!(body_string(response).await, "<html>athena</html>", "{path}");
        }
    }

    #[tokio::test]
    async fn missing_assets_never_fall_back_to_html() {
        let spa = Spa::new(static_fixture());
        let response = spa.respond(navigate("/assets/stale-chunk.js")).await;

        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        assert_ne!(
            response.headers().get(header::CONTENT_TYPE),
            Some(&HeaderValue::from_static("text/html"))
        );
        assert_ne!(body_string(response).await, "<html>athena</html>");
    }

    #[tokio::test]
    async fn non_navigation_requests_do_not_receive_the_html_shell() {
        let spa = Spa::new(static_fixture());
        let response = spa.respond(get("/missing-resource")).await;

        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        assert_eq!(
            response.headers().get(header::CACHE_CONTROL),
            Some(&HeaderValue::from_static("no-cache"))
        );
        assert_eq!(
            response.headers().get(header::VARY),
            Some(&HeaderValue::from_static("Accept"))
        );
    }

    #[tokio::test]
    async fn rejected_html_media_ranges_do_not_receive_the_html_shell() {
        let spa = Spa::new(static_fixture());
        let response = spa
            .respond(
                Request::builder()
                    .uri("/missing-resource")
                    .header(header::ACCEPT, "text/htmlish, text/html;q=0")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await;

        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn missing_static_dir_disables_spa() {
        let spa = Spa::new(PathBuf::from("/nonexistent/athena-static"));
        let response = spa.respond(get("/anything")).await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn blog_routes_inject_open_graph_and_twitter_meta_for_crawlers_and_browsers() {
        let root = static_fixture();
        fs::write(
            root.join("index.html"),
            "<!doctype html><html><head><title>AthenaLabs</title></head><body><div id=\"root\"></div></body></html>",
        )
        .expect("index");

        let index: BlogIndex = serde_json::from_str(
            r#"{
                "posts": [{
                    "slug": "meta-workflows",
                    "title": "Meta @workflows for \"Computational\" Research",
                    "summary": "Workflows that build workflows.",
                    "ogImage": "/media/blog/meta-workflows/og.png",
                    "published": true
                }]
            }"#,
        )
        .expect("parse blog index");

        let spa =
            Spa::with_blog_posts_for_test(root, "https://buildathena.dev".to_owned(), index.posts);

        // X/Twitterbot sends Accept: */*
        let crawler_req = Request::builder()
            .uri("/blog/meta-workflows")
            .header(header::ACCEPT, "*/*")
            .body(Body::empty())
            .expect("request");
        let response = spa.respond(crawler_req).await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = body_string(response).await;
        assert!(body.contains(
            "<title>Meta @workflows for &quot;Computational&quot; Research — AthenaLabs</title>"
        ));
        assert!(body.contains(
            "property=\"og:title\" content=\"Meta @workflows for &quot;Computational&quot; Research\""
        ));
        assert!(body.contains(
            "property=\"og:url\" content=\"https://buildathena.dev/blog/meta-workflows\""
        ));
        assert!(body.contains(
            "property=\"og:image\" content=\"https://buildathena.dev/media/blog/meta-workflows/og.png\""
        ));
        assert!(body.contains("name=\"twitter:card\" content=\"summary_large_image\""));

        // Blog index route gets blog index metadata
        let index_res = spa.respond(navigate("/blog")).await;
        assert_eq!(index_res.status(), StatusCode::OK);
        let index_body = body_string(index_res).await;
        assert!(index_body.contains("<title>Blog — AthenaLabs</title>"));
        assert!(index_body.contains("property=\"og:url\" content=\"https://buildathena.dev/blog\""));
    }
}
