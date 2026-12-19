use super::*;

#[tokio::test]
async fn server_rejects_incompatible_and_oversized_requests() {
    let mut wrong_version = header(REQUEST, 0);
    wrong_version[4] += 1;
    for (request, expected) in [
        (wrong_version, INCOMPATIBLE),
        (header(REQUEST, 1), TOO_LARGE),
    ] {
        let (mut client, server) = tokio::io::duplex(64);
        let service = tokio::spawn(respond(
            server,
            Arc::new(|| -> u32 {
                panic!("invalid requests must not collect a snapshot");
            }),
        ));
        client.write_all(&request).await.unwrap();
        assert_eq!(read_header(&mut client).await.unwrap(), header(expected, 0));
        drop(client);
        service.await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn both_sides_enforce_the_response_limit() {
    let (client, server) = tokio::io::duplex(64);
    let service = tokio::spawn(respond(server, Arc::new(|| "a".repeat(MAX_RESPONSE))));
    assert_eq!(request(client).await.err(), Some(DiscoveryIssue::TooLarge));
    service.await.unwrap().unwrap();

    let (client, mut server) = tokio::io::duplex(64);
    let service = tokio::spawn(async move {
        assert_eq!(read_header(&mut server).await.unwrap(), header(REQUEST, 0));
        server
            .write_all(&header(OK, MAX_RESPONSE + 1))
            .await
            .unwrap();
    });
    assert_eq!(request(client).await.err(), Some(DiscoveryIssue::TooLarge));
    service.await.unwrap();
}

#[tokio::test]
async fn only_unlocked_registrations_are_removed() {
    let root = tempfile::tempdir().unwrap();
    let stale = root
        .path()
        .join(format!("{}{REGISTRY_SUFFIX}", "s".repeat(ID_LENGTH)));
    let busy = root
        .path()
        .join(format!("{}{REGISTRY_SUFFIX}", "b".repeat(ID_LENGTH)));
    File::create(&stale).unwrap();
    let lease = File::create(&busy).unwrap();
    lease.lock().unwrap();
    let discovery = discover_read_only(root.path()).await;
    assert!(discovery.snapshots.is_empty());
    assert_eq!(discovery.issues.len(), 1);
    assert!(stale.exists());
    let discovery = discover_with_diagnostics(root.path()).await;
    assert!(discovery.snapshots.is_empty());
    assert_eq!(discovery.issues.len(), 1);
    assert!(!stale.exists());
    assert!(busy.exists());
    drop(lease);
    assert!(
        discover_with_diagnostics(root.path())
            .await
            .issues
            .is_empty()
    );
    assert!(!busy.exists());
}
