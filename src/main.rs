use std::collections::HashMap;
use std::env;
use std::process::ExitCode;
use std::thread;
use std::time::{Duration, Instant};

use diavasi_client::{Batch, ClientError, Decision, Options, run};

fn main() -> ExitCode {
    let mut args = env::args().skip(1);
    let mut addr = None;
    let mut ca = None;
    let mut token = None;
    let mut group = None;
    let mut consumer = "rust".to_string();
    let mut total = None;
    let mut max_in_flight = 1u32;
    let mut halt_after = 0u32;
    let mut nack_first = false;
    let mut poison_record: Option<u64> = None;
    let mut retry_after_ms: Option<u64> = None;
    let mut slow_ms = 0u64;
    let mut auto_renew = false;
    while let Some(flag) = args.next() {
        match flag.as_str() {
            "--nack-first" => nack_first = true,
            "--auto-renew" => auto_renew = true,
            "--addr" => addr = args.next(),
            "--ca" => ca = args.next(),
            "--token" => token = args.next(),
            "--group" => group = args.next(),
            "--consumer" => consumer = args.next().unwrap_or(consumer),
            "--total" => {
                total = args.next().and_then(|raw| raw.parse().ok());
            }
            "--max-in-flight" => {
                max_in_flight = args.next().and_then(|raw| raw.parse().ok()).unwrap_or(1);
            }
            "--halt-after" => {
                halt_after = args.next().and_then(|raw| raw.parse().ok()).unwrap_or(0);
            }
            "--poison-record" => {
                poison_record = args.next().and_then(|raw| raw.parse().ok());
            }
            "--retry-after-ms" => {
                retry_after_ms = args.next().and_then(|raw| raw.parse().ok());
            }
            "--slow-ms" => {
                slow_ms = args.next().and_then(|raw| raw.parse().ok()).unwrap_or(0);
            }
            other => {
                eprintln!("unknown argument {other}");
                return ExitCode::from(2);
            }
        }
    }
    let (Some(addr), Some(ca), Some(token), Some(group), Some(total)) =
        (addr, ca, token, group, total)
    else {
        eprintln!(
            "usage: diavasi-consume --addr --ca --token --group --total [--nack-first] [--poison-record N] [--retry-after-ms N] [--slow-ms N] [--auto-renew]"
        );
        return ExitCode::from(2);
    };
    let pem = match std::fs::read(&ca) {
        Ok(pem) => pem,
        Err(err) => {
            eprintln!("read ca: {err}");
            return ExitCode::from(1);
        }
    };
    let mut opts = Options::new(addr, pem, token, group, consumer);
    opts.max_in_flight = max_in_flight;
    opts.expect_records = Some(total);
    opts.auto_renew = auto_renew;
    if halt_after > 0 {
        opts.halt_after_acks = Some(halt_after);
    }
    let mut seen: HashMap<u64, u64> = HashMap::new();
    let mut nacked_once = false;
    let mut nack_at: Option<Instant> = None;
    opts.handler = Some(Box::new(move |batch: &Batch| {
        if slow_ms > 0 {
            thread::sleep(Duration::from_millis(slow_ms));
        }
        let mut old_attempt = None;
        for record in &batch.records {
            if let Some(prev) = seen.get(&record.record_id) {
                if *prev != batch.attempt_id {
                    old_attempt = Some(*prev);
                }
            }
        }
        if let Some(old) = old_attempt {
            println!("redelivered {old} {}", batch.attempt_id);
            if retry_after_ms.is_some() {
                if let Some(start) = nack_at.take() {
                    println!("retry_gap_ms {}", start.elapsed().as_millis());
                }
            }
        }
        for record in &batch.records {
            seen.insert(record.record_id, batch.attempt_id);
        }
        if let Some(target) = poison_record {
            if batch
                .records
                .iter()
                .any(|record| record.record_id == target)
            {
                return Ok(Decision::Poison {
                    reason: Some("demo_poison".to_string()),
                });
            }
        }
        if !nacked_once {
            if let Some(ms) = retry_after_ms {
                nacked_once = true;
                nack_at = Some(Instant::now());
                return Ok(Decision::RetryAfter { ms, reason: None });
            }
            if nack_first {
                nacked_once = true;
                return Ok(Decision::Retry { reason: None });
            }
        }
        Ok(Decision::Ack)
    }));
    match run(opts) {
        Ok(report) => {
            println!("record_ids {}", join_ids(&report.record_ids));
            println!("batch_ids {}", join_ids(&report.batch_ids));
            println!("ack_attempts {}", join_ids(&report.ack_attempts));
            println!("deliveries {}", join_ids(&report.deliveries));
            println!("renews {}", report.renews);
            println!(
                "rust consumed {} records in {} batches",
                report.record_ids.len(),
                report.batch_ids.len()
            );
            ExitCode::SUCCESS
        }
        Err(ClientError::Protocol { code, message }) => {
            eprintln!("protocol error {code}: {message}");
            ExitCode::from(code.min(255) as u8)
        }
        Err(err) => {
            eprintln!("{err}");
            ExitCode::from(1)
        }
    }
}

fn join_ids(ids: &[u64]) -> String {
    ids.iter()
        .map(|id| id.to_string())
        .collect::<Vec<_>>()
        .join(" ")
}
