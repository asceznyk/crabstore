use rand::Rng;
use reqwest::Client;
use std::env;
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::task::JoinSet;

type BenchError = Box<dyn std::error::Error + Send + Sync>;

struct BenchConfig {
  client: Arc<Client>,
  base_url: String,
  prefix: String,
  count: usize,
  workers: usize,
  payload: Arc<String>,
}

async fn remote_delete(client: &Client, remote: &str) -> Result<(), BenchError> {
  let response = client.delete(remote).send().await?;
  if response.status() != reqwest::StatusCode::NO_CONTENT {
    return Err(format!("DELETE: wrong status {}", response.status()).into());
  }
  Ok(())
}

async fn remote_put(client: &Client, remote: &str, body: &str) -> Result<(), BenchError> {
  let response = client.put(remote).body(body.to_owned()).send().await?;
  if response.status() != reqwest::StatusCode::CREATED && response.status() != reqwest::StatusCode::NO_CONTENT {
    return Err(format!("PUT: wrong status {}", response.status()).into());
  }
  Ok(())
}

async fn remote_get(client: &Client, remote: &str) -> Result<String, BenchError> {
  let response = client.get(remote).send().await?;
  if response.status() != reqwest::StatusCode::OK {
    return Err(format!("GET: wrong status {}", response.status()).into());
  }
  Ok(response.text().await?)
}

async fn run_parallel<F, Fut>(
  count: usize,
  workers: usize,
  operation: F,
) -> Result<Duration, BenchError>
where
  F: Fn(usize) -> Fut + Send + Sync + 'static,
  Fut: Future<Output = Result<(), BenchError>> + Send + 'static,
{
  let operation = Arc::new(operation);
  let start = Instant::now();
  let mut tasks = JoinSet::new();
  for worker in 0..workers {
    let operation = Arc::clone(&operation);
    let n_ops = count / workers + usize::from(worker < count % workers);
    let offset = worker * (count / workers) + worker.min(count % workers);
    tasks.spawn(async move {
      for i in offset..offset + n_ops {
        operation(i).await?;
      }
      Ok::<(), BenchError>(())
    });
  }
  while let Some(result) = tasks.join_next().await {
    result??;
  }
  Ok(start.elapsed())
}

fn report(name: &str, count: usize, payload_size: usize, elapsed: Duration) {
  let throughput = count as f64 / elapsed.as_secs_f64();
  let mib_per_sec = (count * payload_size) as f64 / (1024.0 * 1024.0) / elapsed.as_secs_f64();
  println!(
    "{:<10} {:>8} operations | {:>10.3?} | {:>10.2} op/s | {:>10.2} MiB/s",
    name, count, elapsed, throughput, mib_per_sec
  );
}

async fn seed_data(config: &BenchConfig) -> Result<(), BenchError> {
  let client = Arc::clone(&config.client);
  let base_url = config.base_url.clone();
  let prefix = config.prefix.clone();
  let payload = Arc::clone(&config.payload);
  run_parallel(config.count, config.workers, move |i| {
    let client = Arc::clone(&client);
    let payload = Arc::clone(&payload);
    let url = format!("{}/{}-{}", base_url, prefix, i);
    async move {
      remote_put(&client, &url, &payload).await
    }
  }).await?;
  Ok(())
}

async fn benchmark_put(config: &BenchConfig) -> Result<Duration, BenchError> {
  let client = Arc::clone(&config.client);
  let base_url = config.base_url.clone();
  let prefix = config.prefix.clone();
  let payload = Arc::clone(&config.payload);
  run_parallel(config.count, config.workers, move |i| {
    let client = Arc::clone(&client);
    let payload = Arc::clone(&payload);
    let url = format!("{}/{}-{}", base_url, prefix, i);
    async move {
      remote_put(&client, &url, &payload).await
    }
  }).await
}

async fn benchmark_get(config: &BenchConfig) -> Result<Duration, BenchError> {
  let client = Arc::clone(&config.client);
  let base_url = config.base_url.clone();
  let prefix = config.prefix.clone();
  let payload = Arc::clone(&config.payload);
  run_parallel(config.count, config.workers, move |i| {
    let client = Arc::clone(&client);
    let payload = Arc::clone(&payload);
    let url = format!("{}/{}-{}", base_url, prefix, i);
    async move {
      let body = remote_get(&client, &url).await?;
      if body.as_bytes() != payload.as_bytes() {
        return Err(format!("GET: value mismatch for key {}", i).into());
      }
      Ok(())
    }
  }).await
}

async fn benchmark_delete(config: &BenchConfig) -> Result<Duration, BenchError> {
  let client = Arc::clone(&config.client);
  let base_url = config.base_url.clone();
  let prefix = config.prefix.clone();
  run_parallel(config.count, config.workers, move |i| {
    let client = Arc::clone(&client);
    let url = format!("{}/{}-{}", base_url, prefix, i);
    async move {
      remote_delete(&client, &url).await
    }
  }).await
}

async fn benchmark_all(config: &BenchConfig) -> Result<(), BenchError> {
  println!("\nRunning all benchmarks...");
  let put_time = benchmark_put(config).await?;
  report("PUT", config.count, config.payload.len(), put_time);
  let get_time = benchmark_get(config).await?;
  report("GET", config.count, config.payload.len(), get_time);
  let delete_time = benchmark_delete(config).await?;
  report("DELETE", config.count, 0, delete_time);
  let total_time = put_time + get_time + delete_time;
  println!("---------------------------------------------------------------");
  report("TOTAL", config.count * 3, config.payload.len(), total_time);
  Ok(())
}

async fn run_benchmark(config: &BenchConfig, mode: &str) -> Result<(), BenchError> {
  match mode {
    "put" => {
      let elapsed = benchmark_put(config).await?;
      report("PUT", config.count, config.payload.len(), elapsed);
    }
    "get" => {
      seed_data(config).await?;
      let elapsed = benchmark_get(config).await?;
      report("GET", config.count, config.payload.len(), elapsed);
    }
    "delete" => {
      seed_data(config).await?;
      let elapsed = benchmark_delete(config).await?;
      report("DELETE", config.count, 0, elapsed);
    }
    "all" => {
      benchmark_all(config).await?;
    }
    _ => return Err("usage: benchmark <port> <put|get|delete|all> <payload_size> <count>".into()),
  }
  Ok(())
}

#[tokio::main]
async fn main() -> Result<(), BenchError> {
  let args: Vec<String> = env::args().collect();
  if args.len() != 6 {
    eprintln!("usage: {} <port> <put|get|delete|all> <payload_size> <count> <workers>", args[0]);
    std::process::exit(1);
  }
  let port = &args[1];
  let mode = &args[2];
  let payload_size: usize = args[3].parse()?;
  let count: usize = args[4].parse()?;
  let workers: usize = args[5].parse()?;
  if count == 0 || payload_size == 0 || workers == 0 {
    return Err("payload_size, count and workers must be greater than zero".into());
  }
  let config = BenchConfig {
    client: Arc::new(
      Client::builder()
        .pool_max_idle_per_host(100)
        .build()?
    ),
    base_url: format!("http://localhost:{}", port),
    prefix: format!("benchmark-{}", rand::rng().random::<u64>()),
    count,
    workers,
    payload: Arc::new("A".repeat(payload_size)),
  };
  println!("Starting benchmark: {}", mode);
  println!("Payload size: {} bytes ({:.2} MiB)", payload_size, payload_size as f64 / 1048576.0);
  println!("Operations: {}", count);
  println!("Workers: {}", config.workers);
  run_benchmark(&config, mode).await?;
  Ok(())
}
