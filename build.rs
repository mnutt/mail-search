fn main() {
    #[cfg(feature = "sandstorm")]
    {
        let sandstorm_include = std::env::var("SANDSTORM_CAPNP_INCLUDE")
            .unwrap_or_else(|_| "/opt/sandstorm/latest/usr/include".to_string());

        capnpc::CompilerCommand::new()
            .import_path(&sandstorm_include)
            .file("capnp/mail-feed.capnp")
            .file(format!("{sandstorm_include}/sandstorm/email.capnp"))
            .file(format!("{sandstorm_include}/sandstorm/activity.capnp"))
            .file(format!("{sandstorm_include}/sandstorm/grain.capnp"))
            .file(format!("{sandstorm_include}/sandstorm/identity.capnp"))
            .file(format!("{sandstorm_include}/sandstorm/util.capnp"))
            .file(format!("{sandstorm_include}/sandstorm/powerbox.capnp"))
            .file(format!(
                "{sandstorm_include}/sandstorm/sandstorm-http-bridge.capnp"
            ))
            .run()
            .expect("compile capnp schemas");
    }
}
