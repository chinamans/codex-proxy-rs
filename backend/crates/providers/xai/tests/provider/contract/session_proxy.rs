//! 真实请求经 xAI Provider 编码与续接时，出口身份只随客户端与根会话变化。

use super::*;

fn client_context(client: &str) -> AttemptContext {
    AttemptContext::new(
        gateway_core::engine::RequestAttemptContext::new(
            ModelRequestId::new("req_pool").unwrap(),
            ClientApiKeyId::new(client).unwrap(),
        ),
        NonZeroU32::new(1).unwrap(),
        SystemTime::now() + Duration::from_secs(30),
        selection_policy(),
        AccountAttemptContext::new(BTreeSet::new(), None, None),
        None,
        CancellationToken::new(),
    )
}

async fn run_turn(
    provider: &Arc<GrokBuildProvider>,
    operation: Operation,
    context: AttemptContext,
) -> ProviderSessionState {
    let mut stream = Arc::clone(provider)
        .execute(provider_request_with_operation("xai", operation), context)
        .await
        .unwrap();
    collect_provider_state(&mut stream)
        .await
        .expect("terminal session update")
}

#[tokio::test]
async fn session_proxy_root_is_client_scoped_ignores_prompt_cache_and_survives_continuation() {
    let transport = StubInferenceTransport::sequence((0..6).map(|_| InferenceMode::Success));
    let provider = provider(StubSelector::success(), transport).await;
    let initial = |session: bool, cache: &str| {
        let mut body = object(
            json!({"model":"client-model","input":"same first message","store":true,"prompt_cache_key":cache}),
        );
        if session {
            body.insert("session_id".into(), json!("shared-session"));
        }
        Operation::Generate(GenerateRequest::from_protocol_payload(
            ProtocolPayload::json_object("openai", body).unwrap(),
        ))
    };
    let first = run_turn(
        &provider,
        initial(true, "cache-A"),
        client_context("key_xai_contract"),
    )
    .await;
    let root = first.payload()["proxy_session"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(root, "shared-session");
    let next = run_turn(
        &provider,
        initial(true, "cache-B"),
        client_context("key_xai_contract"),
    )
    .await;
    assert_eq!(next.payload()["proxy_session"], root);
    let conversation = run_turn(
        &provider,
        contextual_reasoning_replay_operation("shared-session", json!("later message")),
        client_context("key_xai_contract"),
    )
    .await;
    assert_eq!(conversation.payload()["proxy_session"], root);
    let other_client = run_turn(
        &provider,
        initial(true, "cache-A"),
        client_context("key_other_contract"),
    )
    .await;
    assert_ne!(other_client.payload()["proxy_session"], root);
    let anonymous = run_turn(
        &provider,
        initial(false, "cache-A"),
        client_context("key_xai_contract"),
    )
    .await;
    assert!(!anonymous.payload().contains_key("proxy_session"));
    let pin = NativeContinuationPin::new(
        PreviousResponseId::new("resp_gateway"),
        PreviousResponseId::new("resp_previous"),
        ClientApiKeyId::new("key_xai_contract").unwrap(),
        ProviderKind::new("xai").unwrap(),
        account_id("provider"),
    );
    let continued = run_turn(&provider, operation_with_state(json!({"model":"client-model","previous_response_id":"resp_gateway","input":"next turn","session_id":"different-frame-value"}), first), context(CancellationToken::new(), Some(ContinuationBinding::Pinned(pin)))).await;
    assert_eq!(continued.payload()["proxy_session"], root);
}

#[tokio::test]
async fn session_proxy_root_admission_errors_never_send_and_explain_fixed_capacity() {
    use gateway_core::provider_ports::SessionProxyError;
    for (reason, code) in [
        (SessionProxyError::Full, "session_proxy_full"),
        (SessionProxyError::Conflict, "session_proxy_conflict"),
        (SessionProxyError::Unavailable, "session_proxy_unavailable"),
    ] {
        let transport = StubInferenceTransport::success();
        let provider = provider(
            StubSelector::failing(GrokSessionSelectorError::SessionProxy(reason)),
            transport.clone(),
        )
        .await;
        let error = match provider
            .execute(provider_request("xai"), client_context("key_xai_contract"))
            .await
        {
            Ok(_) => panic!("session proxy admission unexpectedly succeeded"),
            Err(err) => err,
        };
        assert_eq!(error.send_state(), UpstreamSendState::NotSent);
        assert_eq!(
            error.client_visible_upstream_error().unwrap().code(),
            Some(code)
        );
        assert_eq!(transport.calls.load(Ordering::SeqCst), 0);
    }
}
