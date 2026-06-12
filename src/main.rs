use futures_util::{stream::StreamExt, task};
use lapin::{Connection, ConnectionProperties, ConsumerDelegate, options::*, types::FieldTable};

use chrono::Local;
use std::{sync::Arc, time::Instant};

#[tokio::main]
async fn main() {
    //     let addr : &str = "amqp://guest:guest@127.0.0.1:5672/%2f";

    //     let conn = Connection::connect(addr, ConnectionProperties::default())
    //         .await
    //         .expect("Connection error");

    //     println!("Connected to RabbitMQ");

    //     let channel = conn.create_channel().await.expect("Channel creation error");

    //     channel
    //         .queue_declare(
    //             "hello",
    //             QueueDeclareOptions::default(),
    //             FieldTable::default(),
    //         )
    //         .await
    //         .expect("Queue declaration error");

    //     let mut consumer = channel
    //         .basic_consume(
    //             "hello",
    //             "my-consumer",
    //             BasicConsumeOptions::default(),
    //             FieldTable::default(),
    //         )
    //         .await
    //         .expect("Failed to start consumer");

    //     println!("Waiting for messages...");

    // let mut message_count: u64 = 0;
    // let total_messages: u64 = 1_000_000;

    // // Start timer
    // let start_time = Instant::now();
    // let start_timestamp = Local::now();
    // println!("Started receiving at: {}", start_timestamp);

    //     while let Some(delivery) = consumer.next().await {
    //         match delivery {
    //             Ok(delivery) => {
    //                 let msg = String::from_utf8_lossy(&delivery.data);
    //                 //println!("Received: {}", msg);

    //                 delivery
    //                     .ack(BasicAckOptions::default())
    //                     .await
    //                     .expect("Failed to ack");

    //                 message_count += 1;

    //             if message_count >= total_messages {
    //                 let end_time = Instant::now();
    //                 let end_timestamp = Local::now();
    //                 let elapsed = end_time.duration_since(start_time);

    //                 println!("Finished receiving at: {}", end_timestamp);
    //                 println!("Received {} messages in {:.2?}", message_count, elapsed);
    //                 break;
    //             }

    //             }
    //             Err(e) => eprintln!("Error in consumer: {}", e),
    //         }
    //     }

    let conn = Connection::connect("amqp://127.0.0.1:5672/%2f", ConnectionProperties::default())
        .await
        .expect("Connection failed");

    let channel = conn
        .create_channel()
        .await
        .expect("Channel creation failed");

    channel
        .queue_declare(
            "hello",
            QueueDeclareOptions::default(),
            FieldTable::default(),
        )
        .await
        .expect("Queue declaration error");

    println!("Spawning consumers...");

    let consumer_count = 4;
    let shared_conn = Arc::new(conn);

    for i in 0..consumer_count {
        let conn = shared_conn.clone();

        tokio::task::spawn(async move {
            let channel = conn
                .create_channel()
                .await
                .expect("Channel creation failed");

            let mut consumer = channel
                .basic_consume(
                    "hello",
                    &format!("consumer-{}", i),
                    BasicConsumeOptions::default(),
                    FieldTable::default(),
                )
                .await
                .expect("Failed to start consumer");

            let start_time = Instant::now();

            println!("Consumer-{} started at {}", i, Local::now());

            let mut count: u64 = 0;
            while let Some(delivery) = consumer.next().await {
                match delivery {
                    Ok(delivery) => {
                        let msg = String::from_utf8_lossy(&delivery.data);
                        //println!("Consumer-{} received: {}", i, msg);
                        delivery
                            .ack(BasicAckOptions::default())
                            .await
                            .expect("Ack failed");

                        count += 1;
                        if count >= 250_000 {
                            let end_time = Instant::now();
                            let end_timestamp = Local::now();
                            let elapsed = end_time.duration_since(start_time);
                            println!("Consumer-{} done at {}", i, Local::now());
                            println!("Received {} messages in {:.2?}", count, elapsed);
                            break;
                        }
                    }
                    Err(e) => eprintln!("Consumer-{} error: {}", i, e),
                }
            }
        });
    }

    // Keep the main task alive
    loop {
        tokio::time::sleep(tokio::time::Duration::from_secs(60)).await;
    }
}
