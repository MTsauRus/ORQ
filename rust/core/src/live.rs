//! SRV-215 / SRV-220 position-related kinds, shared by the ingest live tap (which lines are copied to
//! `oht.live.v1` as they are) and the api live normalizer (which lines are read for a position). The rule source is
//! the Spring `LiveNormalizer.isPositional`.

use crate::schema::event_name as event_name_of;

/// The log's kind with the event name translated to the one the rules below use.
fn kind<'a>(event_group: Option<&'a str>, event_name: Option<&'a str>) -> (Option<&'a str>, Option<&'a str>) {
    (event_group, event_name.map(|n| event_group.map_or(n, |g| event_name_of(g, n))))
}

/// The seven position-related kinds; everything else is unrelated without looking at data.
pub fn is_positional(event_group: Option<&str>, event_name: Option<&str>) -> bool {
    let (Some(g), Some(n)) = (event_group, event_name) else {
        return false;
    };
    match event_name_of(g, n) {
        "UNIT_REPORT" => g == "COM",
        "GATE_CHECK" | "REACHED" | "HALT" | "MOVE_ORDER" | "ROUTE_PLAN" => g == "MOT",
        "LOCATE" => g == "SEQ",
        _ => false,
    }
}

/// DSH-524 status signals: not position-related, but the api reads them for the vehicle state (alarm stop · waiting for a
/// command) — `SEQ/PHASE_SHIFT` (main · sub sequence state) and `ALM/ALARM` (alarm raised · cleared). The rule source is the
/// Spring `LiveNormalizer.isStatusSignal`.
pub fn is_status_signal(event_group: Option<&str>, event_name: Option<&str>) -> bool {
    matches!(kind(event_group, event_name), (Some("SEQ"), Some("PHASE_SHIFT")) | (Some("ALM"), Some("ALARM")))
}

/// DSH-531 transfer signals: the hoist command (`TRF/LIFT_ORDER` — targets) and hoist progress (`TRF/LIFT_SAMPLE` —
/// actual hoist · slide positions, about every 0.1 s while a transfer moves). The api forwards them as `hoist` events so the
/// 3D tour draws the hoist from the log itself. The rule source is the Spring `LiveNormalizer.isTransferSignal`.
pub fn is_transfer_signal(event_group: Option<&str>, event_name: Option<&str>) -> bool {
    matches!(kind(event_group, event_name), (Some("TRF"), Some("LIFT_ORDER")) | (Some("TRF"), Some("LIFT_SAMPLE")))
}

/// Lines the ingest copies to `oht.live.v1` as they are: position-related kinds, status signals and transfer signals.
pub fn is_live_copied(event_group: Option<&str>, event_name: Option<&str>) -> bool {
    is_positional(event_group, event_name) || is_status_signal(event_group, event_name) || is_transfer_signal(event_group, event_name)
}

#[cfg(test)]
mod tests {
    use super::{is_live_copied, is_positional, is_status_signal, is_transfer_signal};

    #[test]
    fn status_signals_are_copied_but_not_positional() {
        for (g, n) in [("SEQ", "PHASE_SHIFT"), ("ALM", "ALARM")] {
            assert!(is_status_signal(Some(g), Some(n)), "{g}/{n}");
            assert!(is_live_copied(Some(g), Some(n)), "{g}/{n}");
            assert!(!is_positional(Some(g), Some(n)), "{g}/{n}");
        }
        assert!(is_live_copied(Some("COM"), Some("UNIT_REPORT")));
        assert!(!is_status_signal(Some("ALM"), Some("PHASE_SHIFT")));
        assert!(!is_status_signal(Some("SEQ"), Some("ALARM")));
        assert!(!is_live_copied(Some("HTH"), Some("VITALS")));
        assert!(!is_live_copied(None, Some("ALARM")));
    }

    #[test]
    fn transfer_signals_are_copied_but_not_positional() {
        for (g, n) in [("TRF", "LIFT_ORDER"), ("TRF", "LIFT_SAMPLE")] {
            assert!(is_transfer_signal(Some(g), Some(n)), "{g}/{n}");
            assert!(is_live_copied(Some(g), Some(n)), "{g}/{n}");
            assert!(!is_positional(Some(g), Some(n)), "{g}/{n}");
        }
        assert!(!is_live_copied(Some("TRF"), Some("CLAW")));
        assert!(!is_transfer_signal(Some("MOT"), Some("LIFT_SAMPLE")));
    }

    #[test]
    fn seven_kinds_by_group_and_name() {
        for (g, n) in [
            ("COM", "UNIT_REPORT"),
            ("MOT", "GATE_CHECK"),
            ("MOT", "REACHED"),
            ("MOT", "HALT"),
            ("MOT", "MOVE_ORDER"),
            ("MOT", "ROUTE_PLAN"),
            ("SEQ", "LOCATE"),
        ] {
            assert!(is_positional(Some(g), Some(n)), "{g}/{n}");
        }
        // The name alone is not enough, and parse failures (no kind) are unrelated.
        assert!(!is_positional(Some("MOT"), Some("UNIT_REPORT")));
        assert!(!is_positional(Some("COM"), Some("REACHED")));
        assert!(!is_positional(Some("HTH"), Some("VITALS")));
        assert!(!is_positional(Some(""), Some("")));
        assert!(!is_positional(None, Some("REACHED")));
        assert!(!is_positional(Some("MOT"), None));
    }
}
