mod system {
    use clearcut::system::*;

    #[test]
    fn test_unique_api_key() {
        let system1 = System::new("id", "name", "description");
        let system2 = System::new("id", "name", "description");
        assert_ne!(system1.api_key, system2.api_key);
    }
}
