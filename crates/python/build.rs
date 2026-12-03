fn main() {
    // Python extension modules resolve the interpreter symbols at load time.
    pyo3_build_config::add_extension_module_link_args();
}
