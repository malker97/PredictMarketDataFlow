use std::error::Error;

fn main() -> Result<(), Box<dyn Error + Send + Sync + 'static>> {
    pm_marketdata::init_tracing_from_env()
}
