#[rustvello::task(rate_limit = "10/m", rate_limit_by = "keys", key_arguments = ["customer_id"], concurrency = "task")]
fn my_task(customer_id: u64) -> u64 {
    customer_id
}

fn main() {}
