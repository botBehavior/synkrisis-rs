use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use synkrisis::{Engine, Job, Options};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
};

const TOTAL_BYTES: usize = 512 * 1024 * 1024; // 512 MiB per run

async fn serve_range(data: Arc<Vec<u8>>) -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let data = Arc::clone(&data);
            tokio::spawn(async move {
                let _ = stream.set_nodelay(true);
                let (read_half, mut write_half) = stream.into_split();
                let mut reader = BufReader::new(read_half);
                loop {
                    let mut req_line = String::new();
                    if reader.read_line(&mut req_line).await.unwrap_or(0) == 0 {
                        break;
                    }
                    let mut range: Option<(usize, usize)> = None;
                    let mut line = String::new();
                    loop {
                        line.clear();
                        if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
                            return;
                        }
                        if line == "\r\n" || line == "\n" {
                            break;
                        }
                        if let Some(rest) = line
                            .strip_prefix("Range: bytes=")
                            .or_else(|| line.strip_prefix("range: bytes="))
                        {
                            let rest = rest.trim();
                            if let Some((s, e)) = rest.split_once('-')
                                && let (Ok(s), Ok(e)) = (s.parse::<usize>(), e.parse::<usize>())
                            {
                                range = Some((s, e));
                            }
                        }
                    }
                    if let Some((s, e)) = range {
                        let e = e.min(data.len() - 1);
                        let len = e - s + 1;
                        let header = format!(
                            "HTTP/1.1 206 Partial Content\r\nContent-Length: {len}\r\nContent-Range: bytes {s}-{e}/{}\r\nETag: \"bench-v1\"\r\n\r\n",
                            data.len()
                        );
                        if write_half.write_all(header.as_bytes()).await.is_err() {
                            break;
                        }
                        if write_half.write_all(&data[s..=e]).await.is_err() {
                            break;
                        }
                    } else {
                        let header = format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nETag: \"bench-v1\"\r\n\r\n",
                            data.len()
                        );
                        if write_half.write_all(header.as_bytes()).await.is_err() {
                            break;
                        }
                        if write_half.write_all(&data).await.is_err() {
                            break;
                        }
                    }
                }
            });
        }
    });
    addr
}

#[tokio::main]
async fn main() {
    let mut payload = vec![0x5Au8; TOTAL_BYTES];
    for (i, chunk) in payload.chunks_mut(4096).enumerate() {
        chunk[..8].copy_from_slice(&(i as u64).to_le_bytes());
    }
    let data = Arc::new(payload);
    let addr = serve_range(Arc::clone(&data)).await;
    let tmp = std::env::temp_dir().join(format!("synkrisis-bench-{}", std::process::id()));
    std::fs::create_dir_all(&tmp).unwrap();

    for (label, requests, piece_mb, buf_mb) in [
        ("default (4 req, 4M piece, 32M buf)", 4, 4, 32),
        ("short-form (16 req, 4M piece, 32M buf)", 16, 4, 32),
        ("high (32 req, 4M piece, 128M buf)", 32, 4, 128),
        ("large-piece (16 req, 16M piece, 256M buf)", 16, 16, 256),
    ] {
        let dest = tmp.join(format!("out-{requests}-{piece_mb}.bin"));
        let _ = std::fs::remove_file(&dest);
        let engine = Engine::new(Options {
            requests,
            requests_per_origin: requests,
            buffer_bytes: buf_mb * 1024 * 1024,
            piece_bytes: piece_mb * 1024 * 1024,
            timeout: Duration::from_secs(30),
            bandwidth_bytes_per_second: None,
        })
        .unwrap();
        let job = Job {
            sources: vec![format!("http://{addr}/model.bin").parse().unwrap()],
            destination: dest.clone(),
            length: Some(TOTAL_BYTES as u64),
            sha256: None,
            pieces: None,
            peer: Default::default(),
        };
        let t0 = Instant::now();
        let receipt = engine.fetch(job).await.unwrap();
        let dt = t0.elapsed();
        assert_eq!(receipt.bytes, TOTAL_BYTES as u64);
        // Verify the file outside the timed region without a second 512 MiB allocation.
        let mut f = std::fs::File::open(&dest).unwrap();
        let mut block = vec![0u8; 1024 * 1024];
        assert_eq!(f.metadata().unwrap().len(), TOTAL_BYTES as u64);
        for chunk in data.chunks(block.len()) {
            std::io::Read::read_exact(&mut f, &mut block[..chunk.len()]).unwrap();
            assert_eq!(&block[..chunk.len()], chunk);
        }
        drop(f);
        let mb_s = (receipt.bytes as f64 / (1024.0 * 1024.0)) / dt.as_secs_f64();
        println!(
            "{label:<45} {:>7.1} ms  {:>8.1} MiB/s",
            dt.as_secs_f64() * 1000.0,
            mb_s
        );
        let _ = std::fs::remove_file(&dest);
    }

    let _ = std::fs::remove_dir_all(&tmp);
}
