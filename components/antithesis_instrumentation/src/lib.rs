// Links the Antithesis runtime shim and keeps the linker from dropping it.
// Linux only; empty elsewhere.

#[cfg(target_os = "linux")]
#[link(name = "antithesis_instrumentation", kind = "static")]
extern "C" {
    fn antithesis_load_libvoidstar();
}

#[cfg(target_os = "linux")]
#[used]
#[link_section = ".init_array"]
static _ANTITHESIS_INIT: unsafe extern "C" fn() = antithesis_load_libvoidstar;
