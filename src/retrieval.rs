use crate::{
    config::{EmbeddingService, Retrieval, secret},
    store::{Memory, QueryCancellation, Store},
    types::Event,
};
use anyhow::{Context, Result, bail};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

const DEFAULT_TIMEOUT_SECS: u64 = 30;
const MAX_REQUEST_TIMEOUT_SECS: u64 = 120;

struct RetrievalCancellationGuard(Arc<QueryCancellation>);

impl Drop for RetrievalCancellationGuard {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

/// Reuses a single connection pool for both retrieval providers.
#[derive(Clone)]
pub struct RetrievalClient {
    client: reqwest::Client,
}

impl RetrievalClient {
    pub fn new() -> Result<Self> {
        let timeout = Duration::from_secs(DEFAULT_TIMEOUT_SECS);
        let client = reqwest::Client::builder()
            .connect_timeout(timeout.min(Duration::from_secs(MAX_REQUEST_TIMEOUT_SECS)))
            .timeout(Duration::from_secs(MAX_REQUEST_TIMEOUT_SECS))
            .build()
            .context("build retrieval HTTP client")?;
        Ok(Self { client })
    }

    pub async fn embed_texts(
        &self,
        config: &EmbeddingService,
        texts: &[String],
    ) -> Result<Vec<Vec<f32>>> {
        if texts.is_empty() {
            return Ok(Vec::new());
        }
        let timeout = bounded_timeout(config.timeout_secs)?;
        let key = secret(&config.api_key_env)?;
        let url = format!("{}/embeddings", config.base_url.trim_end_matches('/'));
        let request_body = embedding_request_body(config, texts);
        let response = self
            .client
            .post(url)
            .bearer_auth(key)
            .timeout(timeout)
            .json(&request_body)
            .send()
            .await
            .context("embedding request failed")?;
        if !response.status().is_success() {
            bail!("embedding provider returned an error status");
        }
        let body: Value = response
            .json()
            .await
            .context("invalid embedding response")?;
        parse_embeddings(&body, texts.len(), config.dimensions)
    }

    pub async fn rerank(
        &self,
        config: &Retrieval,
        query: &str,
        candidates: &[Memory],
    ) -> Result<Vec<usize>> {
        if candidates.is_empty() {
            return Ok(Vec::new());
        }
        let service = &config.reranker;
        let timeout = bounded_timeout(config.rerank_timeout_secs.min(service.timeout_secs))?;
        let key = secret(&service.api_key_env)?;
        let documents: Vec<String> = candidates
            .iter()
            .map(|m| format!("{}\n{}", m.subject, m.text))
            .collect();
        let url = format!("{}/rerank", service.base_url.trim_end_matches('/'));
        let response = self
            .client
            .post(url)
            .bearer_auth(key)
            .timeout(timeout)
            .json(
                &json!({"model": service.model, "query": query, "documents": documents,
                "top_n": candidates.len(), "return_documents": false}),
            )
            .send()
            .await
            .context("rerank request failed")?;
        if !response.status().is_success() {
            bail!("rerank provider returned an error status");
        }
        let body: Value = response.json().await.context("invalid rerank response")?;
        parse_rerank(&body, candidates.len())
    }

    pub async fn recall(
        &self,
        config: &Retrieval,
        store: &Store,
        event: &Event,
        query: &str,
        limit: usize,
        include_shared: bool,
        retrieval_budget: Duration,
    ) -> Result<Vec<Memory>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        if !config.enabled {
            if retrieval_budget.is_zero() {
                return Ok(Vec::new());
            }
            let store = store.clone();
            let event = event.clone();
            let query = query.to_owned();
            let cancellation = store.retrieval_query_cancellation();
            let _cancellation_guard = RetrievalCancellationGuard(cancellation.clone());
            let cancellation_for_task = cancellation.clone();
            let task = tokio::task::spawn_blocking(move || {
                store.recall_candidates_cancellable(
                    &event,
                    &query,
                    limit,
                    include_shared,
                    &cancellation_for_task,
                )
            });
            let hits = match tokio::time::timeout(retrieval_budget, task).await {
                Ok(result) => result.context("lexical memory retrieval task failed")??,
                Err(_) => {
                    cancellation.cancel();
                    return Err(anyhow::anyhow!("lexical memory retrieval timed out"));
                }
            };
            return Ok(hits.into_iter().map(|hit| hit.memory).collect());
        }
        if retrieval_budget.is_zero() {
            return Ok(Vec::new());
        }
        let deadline = Instant::now() + retrieval_budget;
        let remaining = || deadline.saturating_duration_since(Instant::now());
        let lexical_store = store.clone();
        let lexical_event = event.clone();
        let lexical_query = query.to_owned();
        let lexical_cancellation = store.retrieval_query_cancellation();
        let _lexical_cancellation_guard = RetrievalCancellationGuard(lexical_cancellation.clone());
        let lexical_cancellation_for_task = lexical_cancellation.clone();
        let lexical_cancellation_in_task = lexical_cancellation_for_task.clone();
        let lexical_task = tokio::task::spawn_blocking(move || {
            lexical_store.recall_candidates_cancellable(
                &lexical_event,
                &lexical_query,
                80,
                include_shared,
                &lexical_cancellation_in_task,
            )
        });
        let lexical = match tokio::time::timeout(remaining(), lexical_task).await {
            Ok(Ok(Ok(hits))) => hits,
            Ok(Ok(Err(error))) => return Err(error),
            Ok(Err(error)) => {
                return Err(anyhow::anyhow!(
                    "lexical memory retrieval task failed: {error}"
                ));
            }
            Err(_) => {
                lexical_cancellation.cancel();
                lexical_cancellation_for_task.cancel();
                return Err(anyhow::anyhow!("lexical memory retrieval timed out"));
            }
        };
        let rerank_cap = Duration::from_secs(config.rerank_timeout_secs.min(3));
        let embed_budget = remaining()
            .saturating_sub(rerank_cap)
            .min(Duration::from_secs(config.embedding.timeout_secs.min(120)));
        if embed_budget.is_zero() {
            return Ok(lexical
                .into_iter()
                .take(limit)
                .map(|hit| hit.memory)
                .collect());
        }
        let query_vector = match tokio::time::timeout(
            embed_budget,
            self.embed_texts(&config.embedding, &[query.to_owned()]),
        )
        .await
        {
            Ok(Ok(mut vectors)) if vectors.len() == 1 => vectors.remove(0),
            _ => {
                return Ok(lexical
                    .into_iter()
                    .take(limit)
                    .map(|hit| hit.memory)
                    .collect());
            }
        };
        let store_for_scan = store.clone();
        let event_for_scan = event.clone();
        let fingerprint = model_fingerprint(&config.embedding);
        let vector_cancellation = store.retrieval_query_cancellation();
        let _vector_cancellation_guard = RetrievalCancellationGuard(vector_cancellation.clone());
        let vector_cancellation_for_task = vector_cancellation.clone();
        let vector_cancellation_in_task = vector_cancellation_for_task.clone();
        let scan = tokio::task::spawn_blocking(move || {
            store_for_scan.recall_vector_candidates_cancellable(
                &event_for_scan,
                &query_vector,
                &fingerprint,
                80,
                include_shared,
                &vector_cancellation_in_task,
            )
        });
        let vector_candidates = match tokio::time::timeout(remaining(), scan).await {
            Err(_) => {
                vector_cancellation.cancel();
                vector_cancellation_for_task.cancel();
                return Ok(lexical
                    .into_iter()
                    .take(limit)
                    .map(|hit| hit.memory)
                    .collect());
            }
            Ok(result) => match result {
                Ok(Ok(rows)) => rows,
                _ => {
                    return Ok(lexical
                        .into_iter()
                        .take(limit)
                        .map(|hit| hit.memory)
                        .collect());
                }
            },
        };
        if vector_candidates.is_empty() {
            return Ok(lexical
                .into_iter()
                .take(limit)
                .map(|hit| hit.memory)
                .collect());
        }

        let mut by_id = std::collections::HashMap::new();
        let lexical_ids: Vec<i64> = lexical.iter().map(|hit| hit.memory.id).collect();
        let vector_ids: Vec<i64> = vector_candidates
            .iter()
            .map(|(memory, _)| memory.id)
            .collect();
        for hit in lexical {
            by_id.insert(hit.memory.id, hit.memory);
        }
        for (memory, _) in vector_candidates {
            by_id.insert(memory.id, memory);
        }
        let fused_ids = reciprocal_rank_fusion(&[&lexical_ids, &vector_ids], 160);
        let fused: Vec<Memory> = fused_ids
            .into_iter()
            .filter_map(|id| by_id.remove(&id))
            .collect();
        let rerank_candidates: Vec<Memory> = fused.iter().take(32).cloned().collect();
        let rerank_budget = remaining().min(rerank_cap);
        let ordered = match tokio::time::timeout(
            rerank_budget,
            self.rerank(config, query, &rerank_candidates),
        )
        .await
        {
            Ok(Ok(indices)) => {
                let mut ordered: Vec<Memory> = indices
                    .into_iter()
                    .map(|i| rerank_candidates[i].clone())
                    .collect();
                ordered.extend(fused.iter().skip(rerank_candidates.len()).cloned());
                ordered
            }
            _ => fused,
        };
        Ok(ordered.into_iter().take(limit).collect())
    }
}

fn bounded_timeout(seconds: u64) -> Result<Duration> {
    if !(1..=MAX_REQUEST_TIMEOUT_SECS).contains(&seconds) {
        bail!("invalid retrieval request timeout");
    }
    Ok(Duration::from_secs(seconds))
}

pub fn model_fingerprint(service: &EmbeddingService) -> String {
    let mut hash = Sha256::new();
    hash.update(service.base_url.trim_end_matches('/').as_bytes());
    hash.update([0]);
    hash.update(service.model.as_bytes());
    hex::encode(hash.finalize())
}

pub fn memory_content_hash(subject: &str, text: &str) -> String {
    let mut hash = Sha256::new();
    hash.update(subject.as_bytes());
    hash.update([0]);
    hash.update(text.as_bytes());
    hex::encode(hash.finalize())
}

fn parse_embeddings(
    body: &Value,
    expected_count: usize,
    expected_dimensions: usize,
) -> Result<Vec<Vec<f32>>> {
    let data = body
        .get("data")
        .and_then(Value::as_array)
        .ok_or_else(|| anyhow::anyhow!("invalid embedding response"))?;
    if data.len() != expected_count {
        bail!("invalid embedding response item count");
    }
    let mut items = vec![None; expected_count];
    let mut dimension = None;
    for item in data {
        let index = item
            .get("index")
            .and_then(Value::as_u64)
            .and_then(|i| usize::try_from(i).ok())
            .filter(|&i| i < expected_count)
            .ok_or_else(|| anyhow::anyhow!("invalid embedding response index"))?;
        if items[index].is_some() {
            bail!("duplicate embedding response index");
        }
        let values = item
            .get("embedding")
            .and_then(Value::as_array)
            .ok_or_else(|| anyhow::anyhow!("invalid embedding vector"))?;
        if values.len() != expected_dimensions || dimension.is_some_and(|n| n != values.len()) {
            bail!("invalid embedding vector dimensions");
        }
        dimension = Some(values.len());
        let vector: Vec<f32> = values
            .iter()
            .map(|v| {
                v.as_f64()
                    .filter(|x| x.is_finite())
                    .map(|x| x as f32)
                    .filter(|x| x.is_finite())
                    .ok_or_else(|| anyhow::anyhow!("invalid embedding value"))
            })
            .collect::<Result<_>>()?;
        if vector.iter().map(|v| (*v as f64).powi(2)).sum::<f64>() == 0.0 {
            bail!("invalid zero embedding vector");
        }
        items[index] = Some(vector);
    }
    items
        .into_iter()
        .map(|v| v.ok_or_else(|| anyhow::anyhow!("missing embedding response index")))
        .collect()
}

fn parse_rerank(body: &Value, candidate_count: usize) -> Result<Vec<usize>> {
    let results = body
        .get("results")
        .and_then(Value::as_array)
        .ok_or_else(|| anyhow::anyhow!("invalid rerank response"))?;
    if results.len() != candidate_count {
        bail!("invalid rerank response count");
    }
    let mut indices = Vec::with_capacity(results.len());
    let mut seen = vec![false; candidate_count];
    for result in results {
        let index = result
            .get("index")
            .and_then(Value::as_u64)
            .and_then(|i| usize::try_from(i).ok())
            .filter(|&i| i < candidate_count)
            .ok_or_else(|| anyhow::anyhow!("invalid rerank response index"))?;
        if seen[index] {
            bail!("duplicate rerank response index");
        }
        if let Some(score) = result.get("relevance_score") {
            if !score.as_f64().is_some_and(f64::is_finite) {
                bail!("invalid rerank score");
            }
        }
        seen[index] = true;
        indices.push(index);
    }
    Ok(indices)
}

/// Reciprocal-rank fusion with stable id tie-breaking and a bounded output.
pub fn reciprocal_rank_fusion(lists: &[&[i64]], limit: usize) -> Vec<i64> {
    let mut scores = std::collections::HashMap::<i64, f64>::new();
    for list in lists {
        for (rank, id) in list.iter().enumerate() {
            *scores.entry(*id).or_default() += 1.0 / (60.0 + rank as f64 + 1.0);
        }
    }
    let mut ranked: Vec<_> = scores.into_iter().collect();
    ranked.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    ranked
        .into_iter()
        .take(limit.min(160))
        .map(|(id, _)| id)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn changing_embedding_dimensions_requires_backfill() {
        let store = Store::open(std::path::Path::new(":memory:")).unwrap();
        let event = Event {
            id: "dimension-backfill".into(),
            channel: crate::types::Channel::Onebot,
            scene: crate::types::Scene::Private,
            target: "s".into(),
            sender: "s".into(),
            sender_name: String::new(),
            text: String::new(),
            mentioned: false,
            timestamp: 0,
            attachments: Vec::new(),
            reply_to: None,
            proactive: false,
        };
        store
            .add_memory(&event.session(), "topic", "memory", 2, 10)
            .unwrap();
        let mut service = EmbeddingService::default();
        service.dimensions = 2;
        let fingerprint = model_fingerprint(&service);
        let pending = store.pending_embeddings(&fingerprint, 2, 1).unwrap();
        assert!(
            store
                .save_embedding(&pending[0], &fingerprint, 2, &[1.0, 0.0])
                .unwrap()
        );
        assert!(
            store
                .pending_embeddings(&fingerprint, 2, 1)
                .unwrap()
                .is_empty()
        );

        service.dimensions = 3;
        let outdated = store
            .pending_embeddings(&model_fingerprint(&service), 3, 1)
            .unwrap();
        assert_eq!(outdated.len(), 1);
        assert_eq!(outdated[0].memory_id, pending[0].memory_id);
    }

    #[test]
    fn siliconflow_embeddings_request_includes_configured_dimensions() {
        let service = EmbeddingService {
            model: "Qwen/Qwen3-Embedding-8B".into(),
            dimensions: 768,
            ..EmbeddingService::default()
        };
        assert_eq!(
            embedding_request_body(&service, &["test".to_owned()])["dimensions"],
            768
        );
        let custom = EmbeddingService {
            base_url: "https://custom.example/v1".into(),
            ..service
        };
        assert!(
            embedding_request_body(&custom, &["test".to_owned()])
                .get("dimensions")
                .is_none()
        );
        assert!(
            embedding_request_body(&EmbeddingService::default(), &["test".to_owned()])
                .get("dimensions")
                .is_none()
        );
    }

    #[test]
    fn embedding_indices_are_sorted_and_vectors_validated() {
        let parsed = parse_embeddings(
            &json!({"data":[
                {"index":1,"embedding":[0.0,1.0]},
                {"index":0,"embedding":[1.0,0.0]}
            ]}),
            2,
            2,
        )
        .unwrap();
        assert_eq!(parsed, vec![vec![1.0, 0.0], vec![0.0, 1.0]]);
        assert!(
            parse_embeddings(
                &json!({"data":[{"index":0,"embedding":[0.0]},
            {"index":0,"embedding":[1.0]}]}),
                2,
                1
            )
            .is_err()
        );
        assert!(
            parse_embeddings(&json!({"data":[{"index":0,"embedding":["NaN"]}]}), 1, 1).is_err()
        );
        assert!(
            parse_embeddings(&json!({"data":[{"index":0,"embedding":[0.0,0.0]}]}), 1, 2).is_err()
        );
    }

    #[test]
    fn rerank_indices_are_complete_and_unique() {
        assert_eq!(
            parse_rerank(&json!({"results":[{"index":1},{"index":0}]}), 2).unwrap(),
            vec![1, 0]
        );
        assert!(parse_rerank(&json!({"results":[{"index":2},{"index":0}]}), 2).is_err());
        assert!(parse_rerank(&json!({"results":[{"index":0},{"index":0}]}), 2).is_err());
        assert!(parse_rerank(&json!({"results":[{"index":0}]}), 2).is_err());
    }

    #[test]
    fn fusion_order_is_available_when_reranking_fails() {
        let fused = reciprocal_rank_fusion(&[&[10, 20], &[20, 30]], 3);
        let simulated_rerank: Result<Vec<usize>> = Err(anyhow::anyhow!("provider failure"));
        let selected = simulated_rerank
            .map(|order| order.iter().map(|i| fused[*i]).collect())
            .unwrap_or(fused.clone());
        assert_eq!(selected, vec![20, 10, 30]);
    }

    #[tokio::test]
    async fn zero_budget_skips_retrieval_but_disabled_retrieval_keeps_fts_within_budget() {
        let store = Store::open(std::path::Path::new(":memory:")).unwrap();
        let event = Event {
            id: "zero-budget".into(),
            channel: crate::types::Channel::Onebot,
            scene: crate::types::Scene::Private,
            target: "u".into(),
            sender: "u".into(),
            sender_name: String::new(),
            text: String::new(),
            mentioned: false,
            timestamp: 0,
            attachments: Vec::new(),
            reply_to: None,
            proactive: false,
        };
        store
            .add_memory(&event.session(), "tea", "likes tea", 2, 10)
            .unwrap();
        let client = RetrievalClient::new().unwrap();
        let mut config = Retrieval::default();
        config.enabled = true;

        assert!(
            client
                .recall(&config, &store, &event, "tea", 10, false, Duration::ZERO)
                .await
                .unwrap()
                .is_empty()
        );

        config.enabled = false;
        assert!(
            client
                .recall(&config, &store, &event, "tea", 10, false, Duration::ZERO)
                .await
                .unwrap()
                .is_empty()
        );
        let lexical = client
            .recall(
                &config,
                &store,
                &event,
                "tea",
                10,
                false,
                Duration::from_secs(1),
            )
            .await
            .unwrap();
        assert_eq!(lexical.len(), 1);
    }
}

fn embedding_request_body(config: &EmbeddingService, texts: &[String]) -> Value {
    let is_siliconflow = reqwest::Url::parse(&config.base_url)
        .ok()
        .and_then(|url| {
            url.host_str()
                .map(|host| host.eq_ignore_ascii_case("api.siliconflow.cn"))
        })
        .unwrap_or(false);
    if is_siliconflow && config.model.starts_with("Qwen/Qwen3-") {
        json!({"model": config.model, "input": texts, "encoding_format": "float", "dimensions": config.dimensions})
    } else {
        json!({"model": config.model, "input": texts, "encoding_format": "float"})
    }
}
