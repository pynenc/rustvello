#[rustvello::task(rate_limit = "0/m")]
fn my_task(customer_id: u64) -> u64 {
    customer_id
}

fn main() {}
