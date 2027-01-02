//! The unit tests start a Python of their own. On a Mac whose Python is a framework,
//! such as Apple's, the program finds it only with this path.

fn main() {
    pyo3_build_config::add_python_framework_link_args();
}
