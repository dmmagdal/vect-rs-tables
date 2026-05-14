use std::sync::Arc;
use std::collections::HashMap;
use futures::StreamExt;
use arrow_array::{FixedSizeListArray, RecordBatch, StringArray, Float32Array, RecordBatchIterator};
use arrow_schema::{DataType, Field, Schema};
use lancedb::connection::Connection;
use lancedb::Table;
use lancedb::connect;
// use lancedb::distance::DistanceType;
use lancedb::DistanceType; 
use lancedb::query::{ExecutableQuery, QueryBase};
use lance_arrow::FixedSizeListArrayExt;

async fn create_example_table(conn: &Connection, table_name: &str) -> lancedb::Result<Table> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("text", DataType::Utf8, false),
        Field::new("vector", DataType::FixedSizeList(
            Arc::new(Field::new("item", DataType::Float32, true)),
            3 // Replace with your actual vector dimension
        ), false),
    ]));

    // Initialize with empty data or some initial batches
    let batches = RecordBatchIterator::new(vec![], schema.clone());
    conn.create_table(table_name, Box::new(batches)).execute().await
}

async fn manage_tables(conn: &Connection) -> lancedb::Result<()> {
    // 2. Get list of tables
    // let table_names = conn.table_names().await?;
    let table_names: Vec<String> = conn.table_names().execute().await?; 
    println!("Tables: {:?}", table_names);

    // 3. Remove a table
    if table_names.contains(&"old_table".to_string()) {
        conn.drop_table("old_table").await?;
    }
    Ok(())
}

async fn upsert_data(
    table: &Table, 
    data: HashMap<String, (String, Vec<f32>)>
) -> lancedb::Result<()> {
    // 1. Convert HashMap to Arrow Arrays
    let ids = StringArray::from_iter_values(data.keys());
    let texts = StringArray::from_iter_values(data.values().map(|v| &v.0));
    
    // Flatten vectors for FixedSizeList
    let flat_vectors: Vec<f32> = data.values().flat_map(|v| v.1.clone()).collect();
    let vector_values = Float32Array::from(flat_vectors);
    let dims = 3; // Example dimension
    let vectors = FixedSizeListArray::try_new_from_values(vector_values, dims).unwrap();

    let batch = RecordBatch::try_new(
        table.schema().await?,
        vec![Arc::new(ids), Arc::new(texts), Arc::new(vectors)]
    ).unwrap();

    // 4. Update/Add (Merge Insert)
    // This uses "id" as the primary key to decide whether to update or insert
    let mut merge = table.merge_insert(&["id"]);
    merge.when_matched_update_all(None)
         .when_not_matched_insert_all();
    
    merge.execute(Box::new(RecordBatchIterator::new(vec![Ok(batch)], table.schema().await?))).await
}

async fn search(table: &Table, query_vector: Vec<f32>) -> lancedb::Result<()> {
    // 5. Query by embedding
    let mut results = table
        .vector_search(query_vector)?
        .distance_type(DistanceType::L2) // Or Cosine, Dot
        .limit(5)
        .execute()
        .await?;

    // Iterate through the results stream to clear the warning and see data
    while let Some(batch_result) = results.next().await {
        let batch = batch_result?;
        println!("Search Result Batch:\n{:?}", batch);
    }

    // Results is a Stream of RecordBatches
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 0. Setup Connection
    let uri = "data/sample-lancedb";
    let conn = connect(uri).execute().await?;
    let table_name = "documents_table";

    // --- TEST WORKFLOW ---

    // 1. & 2. Manage and Create
    manage_tables(&conn).await?;
    let table = create_example_table(&conn, table_name).await?;
    manage_tables(&conn).await?;
    println!("Successfully initialized table: {}", table_name);
    println!();

    // 3. Prepare Dummy Data
    let mut dummy_data = HashMap::new();
    dummy_data.insert("doc_1".to_string(), ("Hello world".to_string(), vec![1.0, 0.2, 0.1]));
    dummy_data.insert("doc_2".to_string(), ("LanceDB is fast".to_string(), vec![0.1, 0.9, 0.8]));

    // 4. Add/Update Data
    println!("Upserting data from HashMap...");
    upsert_data(&table, dummy_data).await?;
    println!();

    // 5. Query Data
    let query = vec![0.1, 0.8, 0.9];
    println!("Searching for nearest neighbor to {:?}...", query);
    search(&table, query).await?;
    println!();

    // 6. Final Cleanup (Optional)
    println!("Cleaning up: dropping table...");
    conn.drop_table(table_name).await?;
    manage_tables(&conn).await?;
    println!();
    
    println!("Workflow complete!");
    Ok(())
}

// async fn main() -> Result<(), Box<dyn std::error::Error>> {
//     // 0. Setup Connection
//     let uri = "data/sample-lancedb";
//     let conn = connect(uri).execute().await?;

//     // 1. Define a new table
//     let table_name = "documents_table";
//     let dims = 3;
//     let schema = Arc::new(Schema::new(vec![
//         Field::new("id", DataType::Utf8, false),
//         Field::new("text", DataType::Utf8, false),
//         Field::new("vector", DataType::FixedSizeList(
//             Arc::new(Field::new("item", DataType::Float32, true)),
//             dims
//         ), false),
//     ]));

//     // Initialize empty table
//     let batches = RecordBatchIterator::new(vec![], schema.clone());
//     let table = conn.create_table(table_name, Box::new(batches))
//         .execute()
//         .await?;
//     println!("Created table: {}", table_name);

//     // 2. Get list of tables
//     let tables = conn.table_names().execute().await?;
//     println!("Current tables in DB: {:?}", tables);

//     // 3. Dummy Data: HashMap<ID, (Text, Embedding)>
//     let mut dummy_data = HashMap::new();
//     dummy_data.insert("doc_1".to_string(), ("Hello world".to_string(), vec![1.0, 0.2, 0.1]));
//     dummy_data.insert("doc_2".to_string(), ("LanceDB is fast".to_string(), vec![0.1, 0.9, 0.8]));

//     // 4. Add/Update (Upsert) Logic
//     let ids = StringArray::from_iter_values(dummy_data.keys());
//     let texts = StringArray::from_iter_values(dummy_data.values().map(|v| &v.0));
//     let flat_vecs: Vec<f32> = dummy_data.values().flat_map(|v| v.1.clone()).collect();
//     // let vectors = FixedSizeListArray::try_new_from_values(Float32Array::from(flat_vecs), dims)?;
//     let vectors = FixedSizeListArray::try_new_from_values(Float32Array::from(flat_vecs), dims)?;

//     let batch = RecordBatch::try_new(
//         schema.clone(),
//         vec![Arc::new(ids), Arc::new(texts), Arc::new(vectors)]
//     )?;

//     println!("Upserting data...");
//     // table.merge_insert(&["id"])
//     //     .when_matched_update_all(None)
//     //     .when_not_matched_insert_all()
//     //     .execute(Box::new(RecordBatchIterator::new(vec![Ok(batch)], schema.clone())))
//     //     .await?;
//     // Ensure table is not a &Table if you are in main. 
//     // If you are in a function like `upsert_data(table: &Table...)`, 
//     // the builder chain needs to be handled carefully:

//     let mut upsert_builder = table.merge_insert(&["id"]);
//     upsert_builder
//         .when_matched_update_all(None)
//         .when_not_matched_insert_all();

//     upsert_builder
//         .execute(Box::new(RecordBatchIterator::new(vec![Ok(batch)], schema.clone())))
//         .await?;

//     // 5. Query the table
//     println!("Querying for nearest neighbor to [0.1, 0.8, 0.9]...");
//     let query_vec = vec![0.1, 0.8, 0.9];
//     // let mut results = table
//     //     .vector_search(query_vec)?
//     //     .distance_type(DistanceType::L2)
//     //     .limit(1)
//     //     .execute()
//     //     .await?;
//     let mut results = table
//         .vector_search(query_vec)?
//         .distance_type(DistanceType::L2)
//         .limit(1) // Requires 'use lancedb::query::QueryBase'
//         .execute() // This returns the stream
//         .await?;

//     // In a real app, you'd iterate through the stream of RecordBatches
//     use futures::StreamExt;
//     if let Some(batch) = results.next().await {
//         let b = batch?;
//         println!("Top Result Batch: {:?}", b);
//     }

//     // 6. Cleanup: Remove the table
//     println!("Deleting table...");
//     conn.drop_table(table_name).await?;
    
//     let final_tables = conn.table_names().execute().await?;
//     println!("Final tables in DB: {:?}", final_tables);

//     Ok(())
// }