mod dedup {
    use clearcut::call::{Call, Source};
    use clearcut::dedup::{
        find_best_match, match_candidate, Candidate, DedupConfig, MatchRule, SkewConfig, SkewMode,
        SkewOutcome,
    };

    fn call(start_time: i64, end_time: i64, source_list: Vec<Source>) -> Call {
        Call {
            id: format!("call-{start_time}"),
            system_id: "system".to_string(),
            talkgroup: 42,
            start_time,
            end_time,
            frequency: Some(1),
            source_list,
            ..Default::default()
        }
    }

    fn source(rid: i32, time: i64, position: f64) -> Source {
        Source {
            source: rid,
            time,
            position,
            ..Default::default()
        }
    }

    #[test]
    fn exact_start_time_matches_without_sources() {
        let incoming = call(1_000, 1_010, vec![]);
        let candidate = call(1_000, 1_010, vec![]);

        let matched = match_candidate(&incoming, &candidate, &[], &DedupConfig::default()).unwrap();
        assert_eq!(matched.rule, MatchRule::Exact);
    }

    #[test]
    fn strong_rule_matches_common_radio_with_relative_timing() {
        let incoming = call(1_000, 1_010, vec![source(100, 1_000_500, 0.5)]);
        let mut candidate = call(1_001, 1_011, vec![source(100, 1_001_500, 0.5)]);
        // Frequency is site-local and must not affect the decision.
        candidate.frequency = Some(999);

        let matched = match_candidate(
            &incoming,
            &candidate,
            &candidate.source_list.clone(),
            &DedupConfig::default(),
        )
        .unwrap();

        assert_eq!(matched.rule, MatchRule::Strong);
        assert_eq!(matched.start_delta_secs, 1);
        assert_eq!(matched.common_rids, 1);
        assert_eq!(matched.timing_delta_ms, Some(0.0));
    }

    #[test]
    fn disjoint_radio_sets_never_match() {
        let incoming = call(1_000, 1_010, vec![source(100, 1_000_500, 0.5)]);
        let candidate = call(1_001, 1_011, vec![source(200, 1_001_500, 0.5)]);

        assert!(match_candidate(
            &incoming,
            &candidate,
            &candidate.source_list.clone(),
            &DedupConfig::default(),
        )
        .is_none());
    }

    #[test]
    fn fuzzy_match_requires_source_data() {
        let incoming = call(1_000, 1_010, vec![]);
        let candidate = call(1_001, 1_011, vec![]);

        assert!(match_candidate(&incoming, &candidate, &[], &DedupConfig::default()).is_none());
    }

    #[test]
    fn consecutive_short_calls_without_overlap_do_not_match() {
        let incoming = call(1_004, 1_006, vec![source(100, 1_004_500, 0.5)]);
        let candidate = call(1_000, 1_002, vec![source(100, 1_000_500, 0.5)]);

        assert!(match_candidate(
            &incoming,
            &candidate,
            &candidate.source_list.clone(),
            &DedupConfig::default(),
        )
        .is_none());
    }

    #[test]
    fn best_match_prefers_exact_over_fuzzy() {
        let incoming = call(1_000, 1_010, vec![source(100, 1_000_500, 0.5)]);
        let fuzzy = Candidate {
            call: call(1_001, 1_011, vec![source(100, 1_001_500, 0.5)]),
            sources: vec![source(100, 1_001_500, 0.5)],
        };
        let exact = Candidate {
            call: call(1_000, 1_010, vec![source(100, 1_000_500, 0.5)]),
            sources: vec![source(100, 1_000_500, 0.5)],
        };

        let (index, details) =
            find_best_match(&incoming, &[fuzzy, exact], &DedupConfig::default()).unwrap();

        assert_eq!(index, 1);
        assert_eq!(details.rule, MatchRule::Exact);
    }

    #[test]
    fn strict_skew_logging_mode_flags_without_rejecting() {
        let config = SkewConfig::default();

        assert_eq!(config.evaluate(1_005, 1_000, false), SkewOutcome::Warn);
        assert_eq!(config.evaluate(1_006, 1_000, false), SkewOutcome::Warn);
        assert_eq!(
            config.evaluate(1_016, 1_000, false),
            SkewOutcome::WouldReject
        );
        assert_eq!(config.evaluate(997, 1_000, false), SkewOutcome::WouldReject);
        assert_eq!(config.evaluate(1_000, 1_000, false), SkewOutcome::Ok);
        assert_eq!(
            config.evaluate(2_000_000, 1_000, true),
            SkewOutcome::Historical
        );
    }

    #[test]
    fn strict_skew_enforce_mode_rejects() {
        let config = SkewConfig {
            mode: SkewMode::Enforce,
            ..Default::default()
        };

        assert_eq!(config.evaluate(1_016, 1_000, false), SkewOutcome::Reject);
        assert_eq!(config.evaluate(997, 1_000, false), SkewOutcome::Reject);
        assert_eq!(config.evaluate(1_000, 1_000, false), SkewOutcome::Ok);
    }
}
