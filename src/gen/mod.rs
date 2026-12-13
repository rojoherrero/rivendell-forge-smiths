#[allow(clippy::all, dead_code)]
pub mod forge {
    pub mod common {
        pub mod v1 {
            include!("proto/forge.common.v1.rs");
        }
    }
    pub mod identity {
        pub mod v1 {
            include!("proto/forge.identity.v1.rs");
        }
    }
    pub mod smiths {
        pub mod v1 {
            include!("proto/forge.smiths.v1.rs");
        }
    }
}
