use prost::Message;
use rust_node::net::message::{
    MSG_BLOCK, MSG_BLOCK_CHAIN_INVENTORY, MSG_BLOCK_INVENTORY, MSG_FETCH_INV_DATA, MSG_INVENTORY,
    MSG_LIBP2P_DISCONNECT, MSG_LIBP2P_HELLO, MSG_LIBP2P_PING, MSG_LIBP2P_PONG, MSG_LIBP2P_STATUS,
    MSG_SYNC_BLOCK_CHAIN, MSG_TRON_DISCONNECT, MSG_TRON_HELLO, MSG_TRON_PING, MSG_TRON_PONG,
    MSG_TRX, MSG_TRXS, MSG_TRX_INVENTORY,
};
use rust_node::net::{P2pMessage, TronCodec};
use rust_node::protocol::{p2p, protocol};
use tokio::io::duplex;

#[tokio::test]
async fn roundtrip_libp2p_messages() {
    let cases = vec![
        P2pMessage::Libp2pHello(p2p::HelloMessage {
            network_id: 1,
            version: 11111,
            timestamp: 1_700_000_000,
            ..Default::default()
        }),
        P2pMessage::Libp2pStatus(p2p::StatusMessage {
            network_id: 1,
            version: 11111,
            timestamp: 1_700_000_001,
            ..Default::default()
        }),
        P2pMessage::Libp2pDisconnect(p2p::P2pDisconnectMessage { reason: 4 }),
        P2pMessage::Libp2pPing(p2p::KeepAliveMessage { timestamp: 123456 }),
        P2pMessage::Libp2pPong(p2p::KeepAliveMessage { timestamp: 654321 }),
    ];

    let expected_ids = [
        MSG_LIBP2P_HELLO,
        MSG_LIBP2P_STATUS,
        MSG_LIBP2P_DISCONNECT,
        MSG_LIBP2P_PING,
        MSG_LIBP2P_PONG,
    ];

    for (msg, expected_id) in cases.into_iter().zip(expected_ids) {
        let (mut writer, mut reader) = duplex(4096);
        TronCodec::write_message(&mut writer, &msg, false, "127.0.0.1:18888")
            .await
            .expect("write libp2p message");
        drop(writer);

        let decoded = TronCodec::read_message(&mut reader, false, "127.0.0.1:18888")
            .await
            .expect("read libp2p message");
        assert_eq!(decoded.get_type_id(), expected_id);
        assert_eq!(decoded.name(), msg.name());
    }
}

#[tokio::test]
async fn roundtrip_tron_messages_uncompressed_and_snappy() {
    let tx = protocol::Transaction {
        raw_data: Some(protocol::transaction::Raw {
            timestamp: 1_700_000_000_000,
            ..Default::default()
        }),
        ..Default::default()
    };

    let block_id = protocol::block_inventory::BlockId {
        hash: vec![0xab; 32],
        number: 100,
    };

    let cases = vec![
        P2pMessage::TronHello(protocol::HelloMessage {
            version: 11111,
            timestamp: 12345,
            ..Default::default()
        }),
        P2pMessage::TronDisconnect(protocol::DisconnectMessage { reason: 2 }),
        P2pMessage::TronPing(vec![1, 2, 3, 4]),
        P2pMessage::TronPong(vec![5, 6, 7, 8]),
        P2pMessage::TronInventory(protocol::Inventory {
            r#type: 0,
            ids: vec![vec![0x11; 32], vec![0x22; 32]],
        }),
        P2pMessage::TronFetchInvData(protocol::Inventory {
            r#type: 1,
            ids: vec![vec![0x33; 32]],
        }),
        P2pMessage::TronSyncBlockChain(protocol::BlockInventory {
            ids: vec![block_id.clone()],
            r#type: 0,
        }),
        P2pMessage::TronBlockChainInventory(protocol::ChainInventory {
            ids: vec![protocol::chain_inventory::BlockId {
                hash: vec![0xcd; 32],
                number: 101,
            }],
            remain_num: 5,
        }),
        P2pMessage::TronTrx(tx.clone()),
        P2pMessage::TronTrxs(protocol::Transactions {
            transactions: vec![tx],
        }),
        P2pMessage::TronBlock(protocol::Block::default()),
        P2pMessage::TronBlockInventory(protocol::BlockInventory {
            ids: vec![block_id.clone()],
            r#type: 1,
        }),
        P2pMessage::TronTrxsInventory(protocol::BlockInventory {
            ids: vec![block_id],
            r#type: 0,
        }),
    ];

    let expected_ids = [
        MSG_TRON_HELLO,
        MSG_TRON_DISCONNECT,
        MSG_TRON_PING,
        MSG_TRON_PONG,
        MSG_INVENTORY,
        MSG_FETCH_INV_DATA,
        MSG_SYNC_BLOCK_CHAIN,
        MSG_BLOCK_CHAIN_INVENTORY,
        MSG_TRX,
        MSG_TRXS,
        MSG_BLOCK,
        MSG_BLOCK_INVENTORY,
        MSG_TRX_INVENTORY,
    ];

    for compressed in [false, true] {
        for (msg, expected_id) in cases.iter().zip(expected_ids) {
            let (mut writer, mut reader) = duplex(64 * 1024);
            TronCodec::write_message(&mut writer, msg, compressed, "peer")
                .await
                .expect("write tron message");
            drop(writer);

            let decoded = TronCodec::read_message(&mut reader, compressed, "peer")
                .await
                .expect("read tron message");
            assert_eq!(decoded.get_type_id(), expected_id);
        }
    }
}

#[tokio::test]
async fn large_payload_multibyte_varint_roundtrip() {
    // Payload > 16384 bytes exercises multi-byte varint frame lengths
    let large_ids: Vec<Vec<u8>> = (0..600).map(|i| vec![(i % 256) as u8; 32]).collect();
    let msg = P2pMessage::TronInventory(protocol::Inventory {
        r#type: 0,
        ids: large_ids,
    });

    for compressed in [false, true] {
        let (mut writer, mut reader) = duplex(128 * 1024);
        TronCodec::write_message(&mut writer, &msg, compressed, "peer")
            .await
            .expect("write large inventory");
        drop(writer);

        let decoded = TronCodec::read_message(&mut reader, compressed, "peer")
            .await
            .expect("read large inventory");
        match decoded {
            P2pMessage::TronInventory(inv) => assert_eq!(inv.ids.len(), 600),
            other => panic!("Unexpected variant: {:?}", other.name()),
        }
    }
}

#[tokio::test]
async fn codec_rejects_zero_and_oversized_frames_and_varint_overflow() {
    use tokio::io::AsyncWriteExt;

    // 1. Frame length == 0
    let (mut writer, mut reader) = duplex(64);
    writer.write_all(&[0x00]).await.unwrap();
    drop(writer);
    let err = TronCodec::read_message(&mut reader, false, "peer")
        .await
        .unwrap_err();
    assert!(err.to_string().contains("Invalid frame length"));

    // 2. Frame length > 10MB (e.g. 16MB = 0x80 0x80 0x80 0x08)
    let (mut writer, mut reader) = duplex(64);
    writer.write_all(&[0x80, 0x80, 0x80, 0x08]).await.unwrap();
    drop(writer);
    let err = TronCodec::read_message(&mut reader, false, "peer")
        .await
        .unwrap_err();
    assert!(err.to_string().contains("Invalid frame length"));

    // 3. Varint overflow (> 63 bit shift)
    let (mut writer, mut reader) = duplex(64);
    writer.write_all(&[0x80; 11]).await.unwrap();
    drop(writer);
    let err = TronCodec::read_message(&mut reader, false, "peer")
        .await
        .unwrap_err();
    assert!(err.to_string().contains("Varint overflow"));

    // 4. Truncated EOF
    let (mut writer, mut reader) = duplex(64);
    writer.write_all(&[0x10, 0xfd]).await.unwrap();
    drop(writer);
    let err = TronCodec::read_message(&mut reader, false, "peer")
        .await
        .unwrap_err();
    assert!(err.to_string().contains("IO Error") || err.to_string().contains("Network Error"));
}

#[test]
fn decode_unknown_and_malformed_payloads_falls_back_to_unknown() {
    let msg = P2pMessage::decode(0x77, &[1, 2, 3]);
    assert_eq!(msg.get_type_id(), 0x77);
    assert_eq!(msg.name(), "Unknown");

    // Malformed protobuf for MSG_TRX should not panic, falls back to Unknown
    let malformed = P2pMessage::decode(MSG_TRX, &[0xff, 0xff, 0xff, 0xff]);
    assert_eq!(malformed.name(), "Unknown");

    // Ensure prost::Message::encode works on default HelloMessage
    let h = protocol::HelloMessage::default();
    assert_eq!(h.encode_to_vec().len(), 0);
}
