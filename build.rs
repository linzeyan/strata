//! PostgreSQL's regular expression library (vendor/pgregex: its src/ and include/regex/ as
//! PostgreSQL 17.8 has them, shim/ strata's), for regex.rs: Postgres's own engine, so that
//! patterns read, match and fail as they do there.

fn main() {
    let dir = std::path::Path::new("vendor/pgregex");
    println!("cargo:rerun-if-changed={}", dir.display());
    cc::Build::new()
        .include(dir.join("shim"))
        .include(dir.join("include"))
        .files(
            [
                "src/regcomp.c",
                "src/regexec.c",
                "src/regerror.c",
                "src/regfree.c",
            ]
            .iter()
            .chain(&["shim/strata_regex.c"])
            .map(|f| dir.join(f)),
        )
        .warnings(false)
        .compile("pgregex");
}
