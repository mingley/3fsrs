fn main() {
    let library = std::env::var("ISAL_LIB_DIR").expect("set ISAL_LIB_DIR to the ISA-L build");
    println!("cargo:rerun-if-env-changed=ISAL_LIB_DIR");
    println!("cargo:rustc-link-search=native={library}");
    println!("cargo:rustc-link-lib=static=isal");
}
