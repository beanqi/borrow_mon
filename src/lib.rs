pub mod anomaly;
pub mod collectors;
pub mod config;
pub mod engine;
pub mod sign;
pub mod storage;
pub mod types;
pub mod web;

pub const fn embedded_assets() -> web::StaticAssets {
    web::StaticAssets {
        index_html: include_str!("../web/index.html"),
        style_css: include_str!("../web/style.css"),
        app_js: include_str!("../web/app.js"),
    }
}
