use std::time::{Duration, Instant};

use lapin::options::*;
use lapin::types::FieldTable;
use lapin::{BasicProperties, Connection as LapinConn, ConnectionProperties};
use rumqttc::{
    AsyncClient as Mqtt4Client, ConnectionError as Mqtt4ConnErr, Event as Mqtt4Event,
    EventLoop as Mqtt4EventLoop, Incoming as Mqtt4Incoming, LastWill as Mqtt4LastWill,
    MqttOptions as Mqtt4Options, Outgoing as Mqtt4Outgoing, QoS as Mqtt4QoS,
};
use rumqttc::v5::mqttbytes::v5::LastWill as Mqtt5LastWill;
use rumqttc::v5::mqttbytes::QoS as Mqtt5QoS;
use rumqttc::v5::{
    AsyncClient as Mqtt5Client, Event as Mqtt5Event, EventLoop as Mqtt5EventLoop,
    Incoming as Mqtt5Incoming, MqttOptions as Mqtt5Options,
};
use rumqttc::Outgoing as Mqtt5Outgoing;
use rustmq_compat_rust::{amqp_default_uri, host, mqtt_port, unique_rmq_name};

async fn wait_v4_connack(el: &mut Mqtt4EventLoop) -> rumqttc::ConnAck {
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        let ev = tokio::time::timeout(Duration::from_secs(2), el.poll())
            .await
            .expect("timeout waiting for MQTT v3.1.1 ConnAck")
            .expect("MQTT v3.1.1 connection error");
        if let Mqtt4Event::Incoming(Mqtt4Incoming::ConnAck(ack)) = ev {
            return ack;
        }
    }
    panic!("did not receive MQTT v3.1.1 ConnAck");
}

async fn wait_v4_suback(el: &mut Mqtt4EventLoop) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        let ev = tokio::time::timeout(Duration::from_secs(2), el.poll())
            .await
            .expect("timeout waiting for MQTT v3.1.1 SubAck")
            .expect("MQTT v3.1.1 error");
        if matches!(ev, Mqtt4Event::Incoming(Mqtt4Incoming::SubAck(_))) {
            return;
        }
    }
    panic!("did not receive MQTT v3.1.1 SubAck");
}

async fn clean_disconnect_v4(client: &Mqtt4Client, el: &mut Mqtt4EventLoop) {
    let _ = client.disconnect().await;
    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(300), el.poll()).await {
            Ok(Ok(Mqtt4Event::Outgoing(Mqtt4Outgoing::Disconnect))) => break,
            Ok(Err(_)) | Err(_) => break,
            _ => {}
        }
    }
}

async fn wait_v5_connack(el: &mut Mqtt5EventLoop) -> rumqttc::v5::mqttbytes::v5::ConnAck {
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        let ev = tokio::time::timeout(Duration::from_secs(2), el.poll())
            .await
            .expect("timeout waiting for MQTT v5.0 ConnAck")
            .expect("MQTT v5.0 connection error");
        if let Mqtt5Event::Incoming(Mqtt5Incoming::ConnAck(ack)) = ev {
            return ack;
        }
    }
    panic!("did not receive MQTT v5.0 ConnAck");
}

async fn wait_v5_suback(el: &mut Mqtt5EventLoop) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        let ev = tokio::time::timeout(Duration::from_secs(2), el.poll())
            .await
            .expect("timeout waiting for MQTT v5.0 SubAck")
            .expect("MQTT v5.0 error");
        if matches!(ev, Mqtt5Event::Incoming(Mqtt5Incoming::SubAck(_))) {
            return;
        }
    }
    panic!("did not receive MQTT v5.0 SubAck");
}

async fn clean_disconnect_v5(client: &Mqtt5Client, el: &mut Mqtt5EventLoop) {
    let _ = client.disconnect().await;
    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(300), el.poll()).await {
            Ok(Ok(Mqtt5Event::Outgoing(Mqtt5Outgoing::Disconnect))) => break,
            Ok(Err(_)) | Err(_) => break,
            _ => {}
        }
    }
}

#[tokio::test]
async fn test_mqtt_v311_and_v5_qos_0_1_2_and_wildcards() {
    let h = host();
    let p = mqtt_port();

    // --- Part A: MQTT 3.1.1 QoS 0/1/2 + `+` and `#` wildcards ---
    let ns4 = unique_rmq_name("m4");
    let mut opts4 = Mqtt4Options::new(unique_rmq_name("c4"), &h, p);
    opts4.set_credentials("guest", "guest");
    opts4.set_keep_alive(Duration::from_secs(20));
    let (cli4, mut el4) = Mqtt4Client::new(opts4, 32);

    wait_v4_connack(&mut el4).await;
    cli4.subscribe(format!("{ns4}/+/temp"), Mqtt4QoS::ExactlyOnce).await.unwrap();
    wait_v4_suback(&mut el4).await;
    cli4.subscribe(format!("{ns4}/multi/#"), Mqtt4QoS::ExactlyOnce).await.unwrap();
    wait_v4_suback(&mut el4).await;

    cli4.publish(format!("{ns4}/room1/temp"), Mqtt4QoS::AtMostOnce, false, b"v4-qos0".to_vec()).await.unwrap();
    cli4.publish(format!("{ns4}/multi/a/b"), Mqtt4QoS::AtLeastOnce, false, b"v4-qos1".to_vec()).await.unwrap();
    cli4.publish(format!("{ns4}/room2/temp"), Mqtt4QoS::ExactlyOnce, false, b"v4-qos2".to_vec()).await.unwrap();
    // Non-matching topic (extra level for `+`)
    cli4.publish(format!("{ns4}/room1/sub/temp"), Mqtt4QoS::AtLeastOnce, false, b"v4-nomatch".to_vec()).await.unwrap();

    let mut got4 = Vec::new();
    let mut saw_pubcomp4 = false;
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline && (got4.len() < 3 || !saw_pubcomp4) {
        if let Ok(Ok(ev)) = tokio::time::timeout(Duration::from_millis(500), el4.poll()).await {
            match ev {
                Mqtt4Event::Incoming(Mqtt4Incoming::Publish(msg)) => {
                    got4.push((msg.topic, msg.payload.to_vec()));
                }
                Mqtt4Event::Incoming(Mqtt4Incoming::PubComp(_)) => {
                    saw_pubcomp4 = true;
                }
                _ => {}
            }
        }
    }
    clean_disconnect_v4(&cli4, &mut el4).await;

    assert!(saw_pubcomp4, "MQTT v3.1.1 QoS 2 publish must complete with PUBCOMP");
    assert_eq!(got4.len(), 3, "expected exactly 3 matching v3.1.1 publishes, got {got4:?}");
    assert!(got4.contains(&(format!("{ns4}/room1/temp"), b"v4-qos0".to_vec())));
    assert!(got4.contains(&(format!("{ns4}/multi/a/b"), b"v4-qos1".to_vec())));
    assert!(got4.contains(&(format!("{ns4}/room2/temp"), b"v4-qos2".to_vec())));

    // --- Part B: MQTT 5.0 QoS 0/1/2 + `+` and `#` wildcards ---
    let ns5 = unique_rmq_name("m5");
    let mut opts5 = Mqtt5Options::new(unique_rmq_name("c5"), &h, p);
    opts5.set_credentials("guest", "guest");
    opts5.set_keep_alive(Duration::from_secs(20));
    let (cli5, mut el5) = Mqtt5Client::new(opts5, 32);

    wait_v5_connack(&mut el5).await;
    cli5.subscribe(format!("{ns5}/+/humid"), Mqtt5QoS::ExactlyOnce).await.unwrap();
    wait_v5_suback(&mut el5).await;
    cli5.subscribe(format!("{ns5}/deep/#"), Mqtt5QoS::ExactlyOnce).await.unwrap();
    wait_v5_suback(&mut el5).await;

    cli5.publish(format!("{ns5}/zone1/humid"), Mqtt5QoS::AtMostOnce, false, b"v5-qos0".to_vec()).await.unwrap();
    cli5.publish(format!("{ns5}/deep/x/y/z"), Mqtt5QoS::AtLeastOnce, false, b"v5-qos1".to_vec()).await.unwrap();
    cli5.publish(format!("{ns5}/zone2/humid"), Mqtt5QoS::ExactlyOnce, false, b"v5-qos2".to_vec()).await.unwrap();
    cli5.publish(format!("{ns5}/other/topic"), Mqtt5QoS::AtLeastOnce, false, b"v5-nomatch".to_vec()).await.unwrap();

    let mut got5 = Vec::new();
    let mut saw_pubcomp5 = false;
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline && (got5.len() < 3 || !saw_pubcomp5) {
        if let Ok(Ok(ev)) = tokio::time::timeout(Duration::from_millis(500), el5.poll()).await {
            match ev {
                Mqtt5Event::Incoming(Mqtt5Incoming::Publish(msg)) => {
                    got5.push((String::from_utf8_lossy(&msg.topic).to_string(), msg.payload.to_vec()));
                }
                Mqtt5Event::Incoming(Mqtt5Incoming::PubComp(_)) => {
                    saw_pubcomp5 = true;
                }
                _ => {}
            }
        }
    }
    clean_disconnect_v5(&cli5, &mut el5).await;

    assert!(saw_pubcomp5, "MQTT v5.0 QoS 2 publish must complete with PUBCOMP");
    assert_eq!(got5.len(), 3, "expected exactly 3 matching v5.0 publishes, got {got5:?}");
    assert!(got5.contains(&(format!("{ns5}/zone1/humid"), b"v5-qos0".to_vec())));
    assert!(got5.contains(&(format!("{ns5}/deep/x/y/z"), b"v5-qos1".to_vec())));
    assert!(got5.contains(&(format!("{ns5}/zone2/humid"), b"v5-qos2".to_vec())));
}

#[tokio::test]
async fn test_mqtt_retained_delivery_overwrite_and_clear() {
    let h = host();
    let p = mqtt_port();
    let topic = format!("{}/status", unique_rmq_name("ret"));

    // Publisher connects and sets retained v1
    let mut pub_opts = Mqtt4Options::new(unique_rmq_name("retpub"), &h, p);
    pub_opts.set_credentials("guest", "guest");
    let (pub_cli, mut pub_el) = Mqtt4Client::new(pub_opts, 16);
    wait_v4_connack(&mut pub_el).await;

    pub_cli.publish(&topic, Mqtt4QoS::AtLeastOnce, true, b"ret-v1".to_vec()).await.unwrap();
    loop {
        if matches!(
            tokio::time::timeout(Duration::from_secs(2), pub_el.poll()).await.unwrap().unwrap(),
            Mqtt4Event::Incoming(Mqtt4Incoming::PubAck(_))
        ) {
            break;
        }
    }

    // Sub 1 subscribes -> must immediately receive ret-v1 with retain=true
    let mut s1_opts = Mqtt4Options::new(unique_rmq_name("retsub1"), &h, p);
    s1_opts.set_credentials("guest", "guest");
    let (s1, mut s1_el) = Mqtt4Client::new(s1_opts, 16);
    wait_v4_connack(&mut s1_el).await;
    s1.subscribe(&topic, Mqtt4QoS::AtLeastOnce).await.unwrap();
    let mut got1 = None;
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        if let Mqtt4Event::Incoming(Mqtt4Incoming::Publish(m)) =
            tokio::time::timeout(Duration::from_secs(2), s1_el.poll()).await.unwrap().unwrap()
        {
            got1 = Some((m.payload.to_vec(), m.retain));
            break;
        }
    }
    clean_disconnect_v4(&s1, &mut s1_el).await;
    assert_eq!(got1, Some((b"ret-v1".to_vec(), true)));

    // Overwrite retained with ret-v2
    pub_cli.publish(&topic, Mqtt4QoS::AtLeastOnce, true, b"ret-v2".to_vec()).await.unwrap();
    loop {
        if matches!(
            tokio::time::timeout(Duration::from_secs(2), pub_el.poll()).await.unwrap().unwrap(),
            Mqtt4Event::Incoming(Mqtt4Incoming::PubAck(_))
        ) {
            break;
        }
    }

    // Sub 2 subscribes -> must receive ret-v2 with retain=true
    let mut s2_opts = Mqtt4Options::new(unique_rmq_name("retsub2"), &h, p);
    s2_opts.set_credentials("guest", "guest");
    let (s2, mut s2_el) = Mqtt4Client::new(s2_opts, 16);
    wait_v4_connack(&mut s2_el).await;
    s2.subscribe(&topic, Mqtt4QoS::AtLeastOnce).await.unwrap();
    let mut got2 = None;
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        if let Mqtt4Event::Incoming(Mqtt4Incoming::Publish(m)) =
            tokio::time::timeout(Duration::from_secs(2), s2_el.poll()).await.unwrap().unwrap()
        {
            got2 = Some((m.payload.to_vec(), m.retain));
            break;
        }
    }
    clean_disconnect_v4(&s2, &mut s2_el).await;
    assert_eq!(got2, Some((b"ret-v2".to_vec(), true)));

    // Clear retained with empty payload + retain=true
    pub_cli.publish(&topic, Mqtt4QoS::AtLeastOnce, true, Vec::new()).await.unwrap();
    loop {
        if matches!(
            tokio::time::timeout(Duration::from_secs(2), pub_el.poll()).await.unwrap().unwrap(),
            Mqtt4Event::Incoming(Mqtt4Incoming::PubAck(_))
        ) {
            break;
        }
    }
    clean_disconnect_v4(&pub_cli, &mut pub_el).await;

    // Sub 3 subscribes -> must NOT receive any retained message
    let mut s3_opts = Mqtt4Options::new(unique_rmq_name("retsub3"), &h, p);
    s3_opts.set_credentials("guest", "guest");
    let (s3, mut s3_el) = Mqtt4Client::new(s3_opts, 16);
    wait_v4_connack(&mut s3_el).await;
    s3.subscribe(&topic, Mqtt4QoS::AtLeastOnce).await.unwrap();
    wait_v4_suback(&mut s3_el).await;

    let mut leaked = None;
    let deadline = Instant::now() + Duration::from_millis(250);
    while Instant::now() < deadline {
        if let Ok(Ok(Mqtt4Event::Incoming(Mqtt4Incoming::Publish(m)))) =
            tokio::time::timeout(Duration::from_millis(100), s3_el.poll()).await
        {
            leaked = Some(m.payload.to_vec());
            break;
        }
    }
    clean_disconnect_v4(&s3, &mut s3_el).await;
    assert!(leaked.is_none(), "cleared retained message must NOT be delivered, got {leaked:?}");
}

#[tokio::test]
async fn test_mqtt_lwt_unclean_vs_clean_disconnect() {
    let h = host();
    let p = mqtt_port();
    let will_unclean = format!("{}/lwt/unclean", unique_rmq_name("lwt"));
    let will_clean = format!("{}/lwt/clean", unique_rmq_name("lwt"));

    // Observer subscribes to both will topics
    let mut obs_opts = Mqtt4Options::new(unique_rmq_name("lwtobs"), &h, p);
    obs_opts.set_credentials("guest", "guest");
    let (obs, mut obs_el) = Mqtt4Client::new(obs_opts, 16);
    wait_v4_connack(&mut obs_el).await;
    obs.subscribe(&will_unclean, Mqtt4QoS::AtLeastOnce).await.unwrap();
    wait_v4_suback(&mut obs_el).await;
    obs.subscribe(&will_clean, Mqtt4QoS::AtLeastOnce).await.unwrap();
    wait_v4_suback(&mut obs_el).await;

    // 1. Unclean disconnect (drop TCP without DISCONNECT) -> LWT MUST fire
    {
        let mut opts = Mqtt4Options::new(unique_rmq_name("lwtdie"), &h, p);
        opts.set_credentials("guest", "guest");
        opts.set_last_will(Mqtt4LastWill::new(&will_unclean, b"abrupt-death".to_vec(), Mqtt4QoS::AtLeastOnce, false));
        let (cli, mut el) = Mqtt4Client::new(opts, 8);
        wait_v4_connack(&mut el).await;
        // Drop both without calling disconnect() -> forces TCP EOF
        drop(el);
        drop(cli);
    }

    let mut fired_unclean = None;
    let deadline = Instant::now() + Duration::from_secs(4);
    while Instant::now() < deadline {
        if let Ok(Ok(Mqtt4Event::Incoming(Mqtt4Incoming::Publish(m)))) =
            tokio::time::timeout(Duration::from_millis(500), obs_el.poll()).await
            && m.topic == will_unclean
        {
            fired_unclean = Some(m.payload.to_vec());
            break;
        }
    }
    assert_eq!(
        fired_unclean,
        Some(b"abrupt-death".to_vec()),
        "LWT must fire on unclean TCP disconnect"
    );

    // 2. Clean disconnect (send DISCONNECT packet) -> LWT MUST NOT fire
    {
        let mut opts = Mqtt5Options::new(unique_rmq_name("lwtclean"), &h, p);
        opts.set_credentials("guest", "guest");
        opts.set_last_will(Mqtt5LastWill::new(&will_clean, b"must-not-fire".to_vec(), Mqtt5QoS::AtLeastOnce, false, None));
        let (cli, mut el) = Mqtt5Client::new(opts, 8);
        wait_v5_connack(&mut el).await;
        clean_disconnect_v5(&cli, &mut el).await;
    }

    let mut fired_clean = None;
    let deadline = Instant::now() + Duration::from_millis(300);
    while Instant::now() < deadline {
        if let Ok(Ok(Mqtt4Event::Incoming(Mqtt4Incoming::Publish(m)))) =
            tokio::time::timeout(Duration::from_millis(100), obs_el.poll()).await
            && m.topic == will_clean
        {
            fired_clean = Some(m.payload.to_vec());
            break;
        }
    }
    clean_disconnect_v4(&obs, &mut obs_el).await;
    assert!(
        fired_clean.is_none(),
        "LWT must NOT fire on clean DISCONNECT, got {fired_clean:?}"
    );
}

#[tokio::test]
async fn test_mqtt_persistent_session_offline_qos1_buffering() {
    let h = host();
    let p = mqtt_port();
    let client_id = unique_rmq_name("persist");
    let topic = format!("{}/inbox", unique_rmq_name("psess"));

    // 1. Connect with clean_session=false, subscribe QoS 1, then cleanly disconnect
    {
        let mut opts = Mqtt4Options::new(&client_id, &h, p);
        opts.set_credentials("guest", "guest");
        opts.set_clean_session(false);
        let (cli, mut el) = Mqtt4Client::new(opts, 16);
        let ack = wait_v4_connack(&mut el).await;
        assert!(!ack.session_present, "initial persistent connect should have session_present=false");
        cli.subscribe(&topic, Mqtt4QoS::AtLeastOnce).await.unwrap();
        wait_v4_suback(&mut el).await;
        clean_disconnect_v4(&cli, &mut el).await;
    }

    // 2. While client is offline, another publisher sends 2 QoS 1 messages
    {
        let mut pub_opts = Mqtt4Options::new(unique_rmq_name("offpub"), &h, p);
        pub_opts.set_credentials("guest", "guest");
        let (pub_cli, mut pub_el) = Mqtt4Client::new(pub_opts, 16);
        wait_v4_connack(&mut pub_el).await;

        for body in [b"offline-msg-1".as_slice(), b"offline-msg-2".as_slice()] {
            pub_cli.publish(&topic, Mqtt4QoS::AtLeastOnce, false, body.to_vec()).await.unwrap();
            loop {
                if matches!(
                    tokio::time::timeout(Duration::from_secs(2), pub_el.poll()).await.unwrap().unwrap(),
                    Mqtt4Event::Incoming(Mqtt4Incoming::PubAck(_))
                ) {
                    break;
                }
            }
        }
        clean_disconnect_v4(&pub_cli, &mut pub_el).await;
    }

    // 3. Reconnect with same client_id & clean_session=false (WITHOUT re-subscribing)
    let mut opts2 = Mqtt4Options::new(&client_id, &h, p);
    opts2.set_credentials("guest", "guest");
    opts2.set_clean_session(false);
    let (cli2, mut el2) = Mqtt4Client::new(opts2, 16);
    let ack2 = wait_v4_connack(&mut el2).await;
    assert!(ack2.session_present, "reconnected persistent session MUST report session_present=true");

    let mut received = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline && received.len() < 2 {
        if let Ok(Ok(Mqtt4Event::Incoming(Mqtt4Incoming::Publish(m)))) =
            tokio::time::timeout(Duration::from_millis(500), el2.poll()).await
        {
            received.push(m.payload.to_vec());
        }
    }
    clean_disconnect_v4(&cli2, &mut el2).await;

    assert_eq!(
        received,
        vec![b"offline-msg-1".to_vec(), b"offline-msg-2".to_vec()],
        "persistent session must receive offline QoS 1 buffered messages upon reconnect"
    );
}

#[tokio::test]
async fn test_mqtt_amqp091_bidirectional_bridge_and_auth_reject() {
    let h = host();
    let p = mqtt_port();
    let ns = unique_rmq_name("bridge");

    let lapin_conn = LapinConn::connect(&amqp_default_uri(), ConnectionProperties::default())
        .await
        .unwrap();
    let ch = lapin_conn.create_channel().await.unwrap();
    ch.confirm_select(ConfirmSelectOptions::default()).await.unwrap();

    // Direction 1: MQTT -> AMQP 0-9-1 via amq.topic
    let amqp_q = format!("{ns}.from_mqtt.q");
    ch.queue_declare(amqp_q.as_str().into(), QueueDeclareOptions::default(), FieldTable::default()).await.unwrap();
    ch.queue_bind(
        amqp_q.as_str().into(),
        "amq.topic".into(),
        format!("{ns}.from_mqtt.#").into(),
        QueueBindOptions::default(),
        FieldTable::default(),
    )
    .await
    .unwrap();

    let mut m_opts = Mqtt4Options::new(unique_rmq_name("mbridge"), &h, p);
    m_opts.set_credentials("guest", "guest");
    let (m_cli, mut m_el) = Mqtt4Client::new(m_opts, 16);
    wait_v4_connack(&mut m_el).await;

    // Subscribe MQTT side for Direction 2: AMQP 0-9-1 -> MQTT
    m_cli.subscribe(format!("{ns}/from_amqp/+"), Mqtt4QoS::AtLeastOnce).await.unwrap();
    wait_v4_suback(&mut m_el).await;

    // Publish from MQTT -> AMQP
    m_cli
        .publish(format!("{ns}/from_mqtt/dev1"), Mqtt4QoS::AtLeastOnce, false, b"mqtt-to-amqp".to_vec())
        .await
        .unwrap();
    loop {
        if matches!(
            tokio::time::timeout(Duration::from_secs(2), m_el.poll()).await.unwrap().unwrap(),
            Mqtt4Event::Incoming(Mqtt4Incoming::PubAck(_))
        ) {
            break;
        }
    }

    let mut got_amqp = None;
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        if let Some(m) = ch.basic_get(amqp_q.as_str().into(), BasicGetOptions { no_ack: true }).await.unwrap() {
            got_amqp = Some((m.routing_key.to_string(), m.data.clone()));
            break;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    assert_eq!(
        got_amqp,
        Some((format!("{ns}.from_mqtt.dev1"), b"mqtt-to-amqp".to_vec())),
        "MQTT publish must bridge into AMQP 0-9-1 amq.topic"
    );

    // Publish from AMQP 0-9-1 (amq.topic) -> MQTT
    ch.basic_publish(
        "amq.topic".into(),
        format!("{ns}.from_amqp.dev2").into(),
        BasicPublishOptions::default(),
        b"amqp-to-mqtt",
        BasicProperties::default(),
    )
    .await
    .unwrap()
    .await
    .unwrap();

    let mut got_mqtt = None;
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        if let Ok(Ok(Mqtt4Event::Incoming(Mqtt4Incoming::Publish(m)))) =
            tokio::time::timeout(Duration::from_millis(400), m_el.poll()).await
        {
            got_mqtt = Some((m.topic, m.payload.to_vec()));
            break;
        }
    }
    clean_disconnect_v4(&m_cli, &mut m_el).await;
    lapin_conn.close(200, "done".into()).await.unwrap();

    assert_eq!(
        got_mqtt,
        Some((format!("{ns}/from_amqp/dev2"), b"amqp-to-mqtt".to_vec())),
        "AMQP 0-9-1 publish on amq.topic must bridge into MQTT subscriber"
    );

    // Wrong credentials MUST be rejected for both MQTT 3.1.1 and MQTT 5.0
    let mut bad4 = Mqtt4Options::new(unique_rmq_name("bad4"), &h, p);
    bad4.set_credentials("guest", "wrong-mqtt-password");
    let (_c_bad4, mut el_bad4) = Mqtt4Client::new(bad4, 8);
    let res4 = tokio::time::timeout(Duration::from_secs(3), el_bad4.poll())
        .await
        .expect("timeout on MQTT v3.1.1 bad auth");
    assert!(
        matches!(res4, Err(Mqtt4ConnErr::ConnectionRefused(_)) | Err(_)),
        "MQTT v3.1.1 with wrong password must be rejected, got {res4:?}"
    );

    let mut bad5 = Mqtt5Options::new(unique_rmq_name("bad5"), &h, p);
    bad5.set_credentials("guest", "wrong-mqtt-password");
    let (_c_bad5, mut el_bad5) = Mqtt5Client::new(bad5, 8);
    let res5 = tokio::time::timeout(Duration::from_secs(3), el_bad5.poll())
        .await
        .expect("timeout on MQTT v5.0 bad auth");
    assert!(
        res5.is_err(),
        "MQTT v5.0 with wrong password must be rejected, got {res5:?}"
    );
}
