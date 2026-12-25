use std::str::FromStr;

use chrono::Utc;
use uuid::Uuid;

use crate::domain::errors::DomainError;
use crate::domain::events::{EventContext, InboundIdentityEvent, OutboundSmithEvent};
use crate::domain::model::{
    normalize_specialties, rank_from_worker_roles, Availability, Claims, ProfilePatch, Rank, Role,
    Specialty,
};

#[test]
fn role_and_claims_authorization_helpers() {
    assert!(!Role::Steward.is_worker());
    assert!(Role::MasterSmith.is_worker());
    assert!(Role::Smith.is_worker());
    assert!(!Role::Patron.is_worker());

    let steward = Claims {
        identity_id: Uuid::new_v4(),
        email: "elrond@rivendell.elf".to_string(),
        roles: vec![Role::Steward],
    };
    assert!(steward.has_role(Role::Steward));
    assert!(steward.can_manage_profiles());
    assert!(!steward.is_worker());

    let master = Claims {
        identity_id: Uuid::new_v4(),
        email: "celebrimbor@rivendell.elf".to_string(),
        roles: vec![Role::MasterSmith],
    };
    assert!(master.can_manage_profiles());
    assert!(master.is_worker());

    let patron = Claims {
        identity_id: Uuid::new_v4(),
        email: "aragorn@gondor.men".to_string(),
        roles: vec![Role::Patron],
    };
    assert!(!patron.can_manage_profiles());
    assert!(!patron.is_worker());
}

#[test]
fn enums_roundtrip_display_and_from_str() {
    for (variant, raw) in [
        (Rank::Apprentice, "apprentice"),
        (Rank::Journeyman, "journeyman"),
        (Rank::Master, "master"),
    ] {
        assert_eq!(variant.as_str(), raw);
        assert_eq!(variant.to_string(), raw);
        assert_eq!(Rank::from_str(raw).unwrap(), variant);
    }
    assert!(matches!(
        Rank::from_str("grandmaster"),
        Err(DomainError::Validation(_))
    ));

    for (variant, raw) in [
        (Availability::Available, "available"),
        (Availability::Forging, "forging"),
        (Availability::Resting, "resting"),
        (Availability::Unavailable, "unavailable"),
    ] {
        assert_eq!(variant.as_str(), raw);
        assert_eq!(variant.to_string(), raw);
        assert_eq!(Availability::from_str(raw).unwrap(), variant);
    }
    assert!(matches!(
        Availability::from_str("away"),
        Err(DomainError::Validation(_))
    ));

    for (variant, raw) in [
        (Specialty::Blades, "blades"),
        (Specialty::Armor, "armor"),
        (Specialty::MithrilWork, "mithril_work"),
        (Specialty::Runesmithing, "runesmithing"),
        (Specialty::Jewelry, "jewelry"),
        (Specialty::ArcheryFletching, "archery_fletching"),
        (Specialty::Restoration, "restoration"),
    ] {
        assert_eq!(variant.as_str(), raw);
        assert_eq!(variant.to_string(), raw);
        assert_eq!(Specialty::from_str(raw).unwrap(), variant);
    }
    assert!(matches!(
        Specialty::from_str("potions"),
        Err(DomainError::Validation(_))
    ));
}

#[test]
fn profile_patch_validation_and_helpers() {
    assert!(ProfilePatch::default().is_empty());
    assert!(matches!(
        ProfilePatch::default().validate(),
        Err(DomainError::Validation(_))
    ));

    let blank_name = ProfilePatch {
        display_name: Some("   ".to_string()),
        ..Default::default()
    };
    assert!(matches!(
        blank_name.validate(),
        Err(DomainError::Validation(_))
    ));

    let long_name = ProfilePatch {
        display_name: Some("a".repeat(121)),
        ..Default::default()
    };
    assert!(matches!(
        long_name.validate(),
        Err(DomainError::Validation(_))
    ));

    // Multi-byte UTF-8 display_name is validated by Unicode character count, not byte length.
    let utf8_name_120 = ProfilePatch {
        display_name: Some("ë".repeat(120)),
        ..Default::default()
    };
    assert_eq!(utf8_name_120.display_name.as_ref().unwrap().len(), 240);
    assert!(utf8_name_120.validate().is_ok());

    let utf8_name_121 = ProfilePatch {
        display_name: Some("ë".repeat(121)),
        ..Default::default()
    };
    assert!(matches!(
        utf8_name_121.validate(),
        Err(DomainError::Validation(_))
    ));

    let long_bio = ProfilePatch {
        bio: Some("é".repeat(501)),
        ..Default::default()
    };
    assert!(matches!(
        long_bio.validate(),
        Err(DomainError::Validation(_))
    ));

    let valid = ProfilePatch {
        display_name: Some("Celebrimbor".to_string()),
        bio: Some("é".repeat(500)),
        ..Default::default()
    };
    assert!(!valid.is_empty());
    assert!(valid.validate().is_ok());

    assert_eq!(
        normalize_specialties(&[
            Specialty::Restoration,
            Specialty::Blades,
            Specialty::Restoration,
        ]),
        vec![Specialty::Blades, Specialty::Restoration]
    );

    assert_eq!(
        rank_from_worker_roles(&[Role::Smith, Role::MasterSmith]),
        Some(Rank::Master)
    );
    assert_eq!(
        rank_from_worker_roles(&[Role::Smith]),
        Some(Rank::Journeyman)
    );
    assert_eq!(rank_from_worker_roles(&[Role::Steward, Role::Patron]), None);
}

#[test]
fn event_helpers_report_context_and_subjects() {
    let ctx = EventContext {
        event_id: Uuid::new_v4(),
        correlation_id: "c-1".to_string(),
        causation_id: String::new(),
        occurred_at: Utc::now(),
    };
    let id = Uuid::new_v4();

    let inbound = [
        (
            InboundIdentityEvent::Created {
                ctx: ctx.clone(),
                identity_id: id,
                email: String::new(),
                display_name: String::new(),
                roles: vec![],
            },
            "forge.identity.v1.created",
        ),
        (
            InboundIdentityEvent::RolesUpdated {
                ctx: ctx.clone(),
                identity_id: id,
                previous_roles: vec![],
                current_roles: vec![],
            },
            "forge.identity.v1.roles_updated",
        ),
        (
            InboundIdentityEvent::Deactivated {
                ctx: ctx.clone(),
                identity_id: id,
                reason: String::new(),
            },
            "forge.identity.v1.deactivated",
        ),
    ];
    for (ev, expected) in inbound {
        assert_eq!(ev.event_type(), expected);
        assert_eq!(ev.ctx().event_id, ctx.event_id);
    }

    let outbound = [
        (
            OutboundSmithEvent::Onboarded {
                ctx: ctx.clone(),
                identity_id: id,
                display_name: String::new(),
                rank: Rank::Journeyman,
                availability: Availability::Available,
            },
            "forge.smiths.v1.onboarded",
        ),
        (
            OutboundSmithEvent::ProfileUpdated {
                ctx: ctx.clone(),
                identity_id: id,
                display_name: String::new(),
                rank: Rank::Master,
                specialties: vec![],
                bio: String::new(),
            },
            "forge.smiths.v1.profile_updated",
        ),
        (
            OutboundSmithEvent::AvailabilityChanged {
                ctx: ctx.clone(),
                identity_id: id,
                previous_availability: Availability::Available,
                current_availability: Availability::Forging,
            },
            "forge.smiths.v1.availability_changed",
        ),
        (
            OutboundSmithEvent::Deactivated {
                ctx: ctx.clone(),
                identity_id: id,
                reason: String::new(),
            },
            "forge.smiths.v1.deactivated",
        ),
    ];
    for (ev, expected) in outbound {
        assert_eq!(ev.subject(), expected);
        assert_eq!(ev.ctx().event_id, ctx.event_id);
    }
}
