mod system {
    use clearcut::{ApiKey, System};

    #[test]
    fn test_unique_api_key() {
        let api_key1 = ApiKey::new("id", None);
        let api_key2 = ApiKey::new("id", None);
        assert_ne!(api_key1.api_key, api_key2.api_key);
        assert_eq!(api_key1.system_id, "id");
    }

    #[test]
    fn test_system_has_no_api_key() {
        let system = System::new("id", "name", "description");
        assert_eq!(system.id, "id");
        assert_eq!(system.name, "name");
    }
}
