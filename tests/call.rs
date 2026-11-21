mod call {
    use clearcut::call::Source;

    #[test]
    fn test_source_list_accepts_partial_entries() {
        // Older uploaders send only pos/src; the row must still be usable.
        let sources: Vec<Source> =
            serde_json::from_str(r#"[{"pos":1.25,"src":123}]"#).unwrap();
        assert_eq!(sources.len(), 1);
        assert_eq!(sources[0].source, 123);
        assert_eq!(sources[0].time, 0);
        assert_eq!(sources[0].ota_alias, None);
    }

    #[test]
    fn test_source_list_parses_ota_alias() {
        let sources: Vec<Source> = serde_json::from_str(
            r#"[{"pos":1.25,"src":123,"time":1700000000000,"otaAlias":"ENGINE 1"}]"#,
        )
        .unwrap();
        assert_eq!(sources[0].time, 1700000000000);
        assert_eq!(sources[0].ota_alias.as_deref(), Some("ENGINE 1"));
    }

    #[test]
    fn test_source_list_parses_tag_ota_alias() {
        // Matches trunk-recorder's native srcList key used by backfill.py.
        let sources: Vec<Source> =
            serde_json::from_str(r#"[{"pos":0.0,"src":1,"tag_ota":"MEDIC 7"}]"#).unwrap();
        assert_eq!(sources[0].ota_alias.as_deref(), Some("MEDIC 7"));
    }

    #[test]
    fn test_source_serializes_ota_alias() {
        let mut source = Source {
            source: 1,
            time: 2,
            position: 0.5,
            emergency: 0,
            signal_system: String::new(),
            tag: String::new(),
            ota_alias: Some("ENGINE 1".to_string()),
        };
        let value = serde_json::to_value(&source).unwrap();
        assert_eq!(value.get("otaAlias").unwrap(), "ENGINE 1");
        assert!(value.get("alias").is_none());

        source.ota_alias = None;
        let value = serde_json::to_value(&source).unwrap();
        assert!(value.get("otaAlias").unwrap().is_null());
    }
}
