#[macro_use]
extern crate log;

use std::path::PathBuf;
use std::sync::{Arc, Mutex, RwLock};

use anyhow::anyhow;
use channel::ChannelMessage;
#[cfg(all(feature = "experimental", target_os = "linux"))]
use hdl::BleAdvertiser;
use hdl::MDnsDiscovery;
use rand::distr::Alphanumeric;
use rand::Rng;
use tokio::net::TcpListener;
use tokio::sync::{broadcast, mpsc, watch};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

#[cfg(feature = "experimental")]
use crate::hdl::BleListener;
use crate::hdl::MDnsServer;
use crate::manager::TcpServer;
use crate::utils::RemoteDeviceInfo;

pub mod channel;
mod errors;
mod hdl;
mod manager;
mod utils;

pub use hdl::info::{TransferFile, TransferMetadata};
pub use hdl::{EndpointInfo, OutboundPayload, State, Visibility};
pub use manager::SendInfo;
pub use utils::DeviceType;

pub mod sharing_nearby {
    include!(concat!(env!("OUT_DIR"), "/sharing.nearby.rs"));
}

pub mod securemessage {
    include!(concat!(env!("OUT_DIR"), "/securemessage.rs"));
}

pub mod securegcm {
    include!(concat!(env!("OUT_DIR"), "/securegcm.rs"));
}

pub mod location_nearby_connections {
    include!(concat!(env!("OUT_DIR"), "/location.nearby.connections.rs"));
}

/// Everything [`RQS::new_with`] can configure. Each `RQS` is its own Quick Share endpoint, so
/// several can run side by side in one process (e.g. one receiver per device you want to show up
/// in Android's share sheet), each with its own name, port, endpoint id, mDNS registration and
/// download directory.
#[derive(Debug, Clone)]
pub struct RqsConfig {
    pub visibility: Visibility,
    /// TCP port to listen on; `None` picks a free one.
    pub port_number: Option<u32>,
    /// Where accepted files are written; `None` uses the user's Downloads folder.
    pub download_path: Option<PathBuf>,
    /// Name shown to other devices (mDNS endpoint info and outbound connection requests).
    /// `None` uses this machine's hostname. Not length-checked beyond the protocol's 255 bytes,
    /// but keep it short: some Android devices drop connections whose sender name is 36 bytes or
    /// more, and advertised names may hit a similar limit.
    pub device_name: Option<String>,
    /// Device type advertised alongside the name. Defaults to `DeviceType::Laptop`.
    pub device_type: DeviceType,
    /// 4-byte endpoint id (sent as ASCII on the wire). `None` draws a random alphanumeric one on
    /// every `run()`. A fixed one keeps the mDNS instance name stable across restarts.
    pub endpoint_id: Option<[u8; 4]>,
}

impl Default for RqsConfig {
    fn default() -> Self {
        Self {
            visibility: Visibility::Visible,
            port_number: None,
            download_path: None,
            device_name: None,
            device_type: DeviceType::Laptop,
            endpoint_id: None,
        }
    }
}

#[derive(Debug)]
pub struct RQS {
    tracker: Option<TaskTracker>,
    ctoken: Option<CancellationToken>,
    // Discovery token is different than ctoken because he is on his own
    // - can be cancelled while the ctoken is still active
    discovery_ctk: Option<CancellationToken>,

    // Used to trigger a change in the mDNS visibility (and later on, BLE)
    pub visibility_sender: Arc<Mutex<watch::Sender<Visibility>>>,
    visibility_receiver: watch::Receiver<Visibility>,

    // Only used to send the info "a nearby device is sharing"
    ble_sender: broadcast::Sender<()>,

    port_number: Option<u32>,
    device_name: Option<String>,
    device_type: DeviceType,
    config_endpoint_id: Option<[u8; 4]>,

    // Per instance, so several instances can receive into different directories.
    download_path: Arc<RwLock<Option<PathBuf>>>,

    // Set while running.
    endpoint_id: Option<[u8; 4]>,
    local_port: Option<u16>,

    pub message_sender: broadcast::Sender<ChannelMessage>,
}

impl Default for RQS {
    fn default() -> Self {
        Self::new(Visibility::Visible, None, None)
    }
}

impl RQS {
    pub fn new(
        visibility: Visibility,
        port_number: Option<u32>,
        download_path: Option<PathBuf>,
    ) -> Self {
        Self::new_with(RqsConfig {
            visibility,
            port_number,
            download_path,
            ..Default::default()
        })
    }

    pub fn new_with(config: RqsConfig) -> Self {
        let RqsConfig {
            visibility,
            port_number,
            download_path,
            device_name,
            device_type,
            endpoint_id,
        } = config;

        let (message_sender, _) = broadcast::channel(50);
        let (ble_sender, _) = broadcast::channel(5);

        // Define default visibility as per the args inside the new()
        let (visibility_sender, visibility_receiver) = watch::channel(Visibility::Invisible);
        let _ = visibility_sender.send(visibility);

        Self {
            tracker: None,
            ctoken: None,
            discovery_ctk: None,
            visibility_sender: Arc::new(Mutex::new(visibility_sender)),
            visibility_receiver,
            ble_sender,
            port_number,
            device_name,
            device_type,
            config_endpoint_id: endpoint_id,
            download_path: Arc::new(RwLock::new(download_path)),
            endpoint_id: None,
            local_port: None,
            message_sender,
        }
    }

    pub async fn run(
        &mut self,
    ) -> Result<(mpsc::Sender<SendInfo>, broadcast::Receiver<()>), anyhow::Error> {
        let tracker = TaskTracker::new();
        let ctoken = CancellationToken::new();
        self.tracker = Some(tracker.clone());
        self.ctoken = Some(ctoken.clone());

        let endpoint_id: [u8; 4] = match self.config_endpoint_id {
            Some(id) => id,
            None => {
                let id: Vec<u8> = rand::rng().sample_iter(Alphanumeric).take(4).collect();
                id[..4].try_into()?
            }
        };
        let device_name = match &self.device_name {
            Some(name) => name.clone(),
            None => sys_metrics::host::get_hostname()?,
        };
        let tcp_listener =
            TcpListener::bind(format!("0.0.0.0:{}", self.port_number.unwrap_or(0))).await?;
        let binded_addr = tcp_listener.local_addr()?;
        info!("TcpListener on: {} as {:?}", binded_addr, device_name);
        self.endpoint_id = Some(endpoint_id);
        self.local_port = Some(binded_addr.port());

        // MPSC for the TcpServer
        let send_channel = mpsc::channel(10);
        // Start TcpServer in own "task"
        let mut server = TcpServer::new(
            endpoint_id,
            tcp_listener,
            self.message_sender.clone(),
            send_channel.1,
            RemoteDeviceInfo {
                name: device_name.clone(),
                device_type: self.device_type.clone(),
            },
            self.download_path.clone(),
        )?;
        let ctk = ctoken.clone();
        tracker.spawn(async move { server.run(ctk).await });

        #[cfg(feature = "experimental")]
        {
            // Don't threat BleListener error as fatal, it's a nice to have.
            if let Ok(ble) = BleListener::new(self.ble_sender.clone()).await {
                let ctk = ctoken.clone();
                tracker.spawn(async move { ble.run(ctk).await });
            }
        }

        // Start MDnsServer in own "task"
        let mut mdns = MDnsServer::new(
            endpoint_id,
            binded_addr.port(),
            &device_name,
            self.device_type.clone(),
            self.ble_sender.subscribe(),
            self.visibility_sender.clone(),
            self.visibility_receiver.clone(),
        )?;
        let ctk = ctoken.clone();
        tracker.spawn(async move { mdns.run(ctk).await });

        tracker.close();

        Ok((send_channel.0, self.ble_sender.subscribe()))
    }

    pub fn discovery(
        &mut self,
        sender: broadcast::Sender<EndpointInfo>,
    ) -> Result<(), anyhow::Error> {
        let tracker = self
            .tracker
            .as_ref()
            .ok_or_else(|| anyhow!("The service wasn't first started"))?;

        let ctk = CancellationToken::new();
        self.discovery_ctk = Some(ctk.clone());

        #[cfg(all(feature = "experimental", target_os = "linux"))]
        {
            let ctk_blea = ctk.clone();
            tracker.spawn(async move {
                let blea = match BleAdvertiser::new().await {
                    Ok(b) => b,
                    Err(e) => {
                        error!("Couldn't init BleAdvertiser: {}", e);
                        return;
                    }
                };

                if let Err(e) = blea.run(ctk_blea).await {
                    error!("Couldn't start BleAdvertiser: {}", e);
                }
            });
        }

        let discovery = MDnsDiscovery::new(sender)?;
        tracker.spawn(async move { discovery.run(ctk.clone()).await });

        Ok(())
    }

    pub fn stop_discovery(&mut self) {
        if let Some(discovert_ctk) = &self.discovery_ctk {
            discovert_ctk.cancel();
            self.discovery_ctk = None;
        }
    }

    pub fn change_visibility(&mut self, nv: Visibility) {
        self.visibility_sender
            .lock()
            .unwrap()
            .send_modify(|state| *state = nv);
    }

    pub async fn stop(&mut self) {
        self.stop_discovery();

        if let Some(ctoken) = &self.ctoken {
            ctoken.cancel();
        }

        if let Some(tracker) = &self.tracker {
            tracker.wait().await;
        }

        self.ctoken = None;
        self.tracker = None;
        self.endpoint_id = None;
        self.local_port = None;
    }

    // Setting None here will resume the default settings
    pub fn set_download_path(&self, p: Option<PathBuf>) {
        debug!("Setting the download path to {:?}", p);
        let mut guard = self.download_path.write().unwrap();
        *guard = p;
    }

    /// Endpoint id this instance advertises, while running.
    pub fn endpoint_id(&self) -> Option<[u8; 4]> {
        self.endpoint_id
    }

    /// TCP port this instance listens on, while running.
    pub fn local_port(&self) -> Option<u16> {
        self.local_port
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use prost::Message;
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpStream;

    use super::*;
    use crate::channel::ChannelMessage;
    use crate::location_nearby_connections::OfflineFrame;

    fn receiver(name: &str, endpoint_id: Option<[u8; 4]>) -> RQS {
        RQS::new_with(RqsConfig {
            device_name: Some(name.into()),
            device_type: DeviceType::Phone,
            endpoint_id,
            download_path: Some(std::env::temp_dir()),
            ..Default::default()
        })
    }

    async fn next_inbound(
        msgs: &mut broadcast::Receiver<ChannelMessage>,
        state: State,
    ) -> ChannelMessage {
        loop {
            let m = msgs.recv().await.unwrap();
            let inbound = m.rtype == Some(channel::TransferType::Inbound);
            if inbound && m.state.as_ref() == Some(&state) {
                return m;
            }
        }
    }

    async fn accepts(port: u16) -> bool {
        TcpStream::connect(("127.0.0.1", port)).await.is_ok()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn instances_run_side_by_side_and_stop_independently() {
        let mut a = receiver("Phone A", None);
        let mut b = receiver("Phone B", Some(*b"BBBB"));
        a.run().await.unwrap();
        b.run().await.unwrap();

        let (port_a, port_b) = (a.local_port().unwrap(), b.local_port().unwrap());
        assert_ne!(port_a, port_b);
        assert_ne!(a.endpoint_id(), b.endpoint_id());
        assert_eq!(b.endpoint_id(), Some(*b"BBBB"));
        assert!(accepts(port_a).await && accepts(port_b).await);

        a.stop().await;
        assert_eq!(a.local_port(), None);
        assert!(!accepts(port_a).await);
        assert!(accepts(port_b).await, "stopping one instance stopped another");

        b.stop().await;
    }

    #[test]
    fn download_path_is_per_instance() {
        let a = receiver("A", None);
        let b = receiver("B", None);
        a.set_download_path(Some(PathBuf::from("/tmp/a")));
        b.set_download_path(Some(PathBuf::from("/tmp/b")));

        assert_eq!(utils::get_download_dir(&a.download_path), PathBuf::from("/tmp/a"));
        assert_eq!(utils::get_download_dir(&b.download_path), PathBuf::from("/tmp/b"));
    }

    // The connection request must carry the instance's name and type, or the receiver drops
    // the connection for not matching what this endpoint id advertises.
    #[tokio::test(flavor = "multi_thread")]
    async fn outbound_uses_instance_identity() {
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = peer.local_addr().unwrap().to_string();

        let mut rqs = receiver("StarrLord", Some(*b"SLRD"));
        let (send, _) = rqs.run().await.unwrap();
        send.send(SendInfo {
            id: "t".into(),
            name: "peer".into(),
            addr,
            ob: OutboundPayload::Text("hi".into()),
            sender_name: None,
        })
        .await
        .unwrap();

        let (mut socket, _) = tokio::time::timeout(Duration::from_secs(5), peer.accept())
            .await
            .unwrap()
            .unwrap();
        let mut len = [0u8; 4];
        socket.read_exact(&mut len).await.unwrap();
        let mut buf = vec![0u8; u32::from_be_bytes(len) as usize];
        socket.read_exact(&mut buf).await.unwrap();

        let req = OfflineFrame::decode(&*buf)
            .unwrap()
            .v1
            .unwrap()
            .connection_request
            .unwrap();
        assert_eq!(req.endpoint_id(), "SLRD");
        assert_eq!(req.endpoint_name(), b"StarrLord");
        let info = req.endpoint_info();
        assert_eq!((info[0] >> 1) & 0b111, DeviceType::Phone as u8);
        assert_eq!(&info[18..18 + info[17] as usize], "StarrLord".as_bytes());

        rqs.stop().await;
    }

    // One instance sends a file to another over loopback: the receiver's consent message names
    // the sender and lists each file with its size, and accepting writes it to its own dir.
    #[tokio::test(flavor = "multi_thread")]
    async fn inbound_consent_carries_file_details() {
        use crate::channel::{ChannelAction, ChannelDirection};

        let dir = std::env::temp_dir().join(format!("rqs-inbound-{}", std::process::id()));
        let spool = dir.join("spool");
        std::fs::create_dir_all(&dir).unwrap();
        let src = dir.join("hello.txt");
        std::fs::write(&src, b"hello quick share").unwrap();

        let mut tx = RQS::new_with(RqsConfig {
            device_name: Some("Sender Tab".into()),
            device_type: DeviceType::Tablet,
            ..Default::default()
        });
        let mut rx = receiver("StarrLord", None);
        rx.set_download_path(Some(spool.clone()));
        let (send, _) = tx.run().await.unwrap();
        rx.run().await.unwrap();
        let mut rx_msgs = rx.message_sender.subscribe();

        send.send(SendInfo {
            id: "out".into(),
            name: "StarrLord".into(),
            addr: format!("127.0.0.1:{}", rx.local_port().unwrap()),
            ob: OutboundPayload::Files(vec![src.to_string_lossy().into_owned()]),
            sender_name: None,
        })
        .await
        .unwrap();

        let consent = tokio::time::timeout(
            Duration::from_secs(10),
            next_inbound(&mut rx_msgs, State::WaitingForUserConsent),
        )
        .await
        .unwrap();
        let meta = consent.meta.clone().unwrap();
        let source = meta.source.unwrap();
        assert_eq!(source.name, "Sender Tab");
        assert_eq!(source.device_type, DeviceType::Tablet);
        assert_eq!(meta.files, Some(vec!["hello.txt".to_owned()]));
        assert_eq!(meta.total_bytes, 17);
        assert!(meta.pin_code.is_some());
        let files = meta.file_details.unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].name, "hello.txt");
        assert_eq!(files[0].size, 17);
        assert_eq!(files[0].mime_type, "text/plain");
        assert_eq!(files[0].destination, spool.join("hello.txt").to_string_lossy());

        rx.message_sender
            .send(ChannelMessage {
                id: consent.id,
                direction: ChannelDirection::FrontToLib,
                action: Some(ChannelAction::AcceptTransfer),
                ..Default::default()
            })
            .unwrap();
        tokio::time::timeout(
            Duration::from_secs(10),
            next_inbound(&mut rx_msgs, State::Finished),
        )
        .await
        .unwrap();
        let received = std::fs::read(spool.join("hello.txt")).unwrap();
        assert_eq!(received, b"hello quick share");

        tx.stop().await;
        rx.stop().await;
        std::fs::remove_dir_all(&dir).unwrap();
    }

    // Needs a network with multicast; run with `cargo test -- --ignored`.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore]
    async fn instances_advertise_their_own_names() {
        let mut a = receiver("Advertised A", None);
        let mut b = receiver("Advertised B", None);
        a.run().await.unwrap();
        b.run().await.unwrap();

        let daemon = mdns_sd::ServiceDaemon::new().unwrap();
        let browse = daemon.browse("_FC9F5ED42C8A._tcp.local.").unwrap();
        let mut seen = std::collections::HashMap::new();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while seen.len() < 2 && tokio::time::Instant::now() < deadline {
            let Ok(Ok(mdns_sd::ServiceEvent::ServiceResolved(info))) =
                tokio::time::timeout(Duration::from_secs(1), browse.recv_async()).await
            else {
                continue;
            };
            let (dtype, name) =
                utils::parse_mdns_endpoint_info(info.get_property_val_str("n").unwrap()).unwrap();
            if name.starts_with("Advertised ") {
                seen.insert(name, (dtype, info.get_port()));
            }
        }
        let _ = daemon.shutdown();

        assert_eq!(
            seen.get("Advertised A"),
            Some(&(DeviceType::Phone, a.local_port().unwrap()))
        );
        assert_eq!(
            seen.get("Advertised B"),
            Some(&(DeviceType::Phone, b.local_port().unwrap()))
        );

        a.stop().await;
        b.stop().await;
    }
}
