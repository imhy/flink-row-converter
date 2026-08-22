use flink_row_core::parquet_pipeline::compare_parquet_files;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args();
    let program = args.next().unwrap_or_else(|| "parquet_compare".into());
    let left = args.next().unwrap_or_else(|| {
        eprintln!("usage: {program} <left.parquet> <right.parquet>");
        std::process::exit(2);
    });
    let right = args.next().unwrap_or_else(|| {
        eprintln!("usage: {program} <left.parquet> <right.parquet>");
        std::process::exit(2);
    });
    if args.next().is_some() {
        eprintln!("usage: {program} <left.parquet> <right.parquet>");
        std::process::exit(2);
    }
    let stats = compare_parquet_files(&left, &right)?;
    println!(
        "OK rows={} leftBatches={} rightBatches={} left={} right={}",
        stats.rows, stats.left_batches, stats.right_batches, left, right
    );
    Ok(())
}
