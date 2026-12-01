from pathlib import Path

p = Path("direct-raw-input-probe-source/src/mito2/src/test_util.rs")
source = p.read_text()
start = source.index("pub async fn load_discovery_probe(")
end = source.index("pub fn bench_discovery_probe(", start)
body = source[start:end]
body = body.replace("load_discovery_probe", "load_series_one_batch_probe")
body = body.replace("    table: u32,", "    table: u32,\n    lookahead: bool,")
body = body.replace("-> crate::error::Result<Vec<Vec<datatypes::arrow::record_batch::RecordBatch>>>", "-> crate::error::Result<(f64, Vec<Vec<datatypes::arrow::record_batch::RecordBatch>>)>")
body = body.replace("    let mut groups = Vec::new();", "    let mut inputs = Vec::new();")
body = body.replace("})?.try_collect().await?;", "})?;")
body = body.replace("        groups.push(rows);", "        inputs.push(rows);")
body = body.replace("    Ok(groups)", """    let mut inputs = std::collections::VecDeque::from(inputs);
    let mut groups = Vec::new();
    let mut pending = None;
    let start = std::time::Instant::now();
    while let Some((first, mut stream)) = match pending.take() {
        Some(task) => Some(await_discovery_head(task).await?),
        None => inputs.pop_front().map(|stream| (None, stream)),
    } {
        if lookahead && let Some(mut next) = inputs.pop_front() {
            pending = Some(tokio::spawn(async move {
                let first = next.try_next().await?;
                Ok((first, next))
            }));
        }
        let mut batch_group = Vec::new();
        batch_group.extend(first);
        while let Some(batch) = stream.try_next().await? {
            batch_group.push(batch);
        }
        groups.push(batch_group);
    }
    Ok((start.elapsed().as_secs_f64() * 1000., groups))""")
assert "inputs.push(rows)" in body and ".try_collect().await?" not in body
body += """
async fn await_discovery_head(
    task: tokio::task::JoinHandle<crate::error::Result<(
        Option<datatypes::arrow::record_batch::RecordBatch>,
        crate::read::BoxedRecordBatchStream,
    )>>,
) -> crate::error::Result<(
    Option<datatypes::arrow::record_batch::RecordBatch>,
    crate::read::BoxedRecordBatchStream,
)> {
    use snafu::ResultExt;
    task.await.context(crate::error::JoinSnafu)?
}
"""
with p.open("a") as out:
    out.write(body)
