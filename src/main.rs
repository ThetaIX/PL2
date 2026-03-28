use clap::{Parser, Subcommand};
use colored::*;
use std::collections::HashMap;
use std::env;
use std::error::Error;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, BufWriter};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;

#[derive(Parser)]
#[command(name = "chat_app")]
#[command(about = "TCP Chat server+client", long_about = None)]
struct Cli {
    #[command(subcommand)]
    mode: Mode,
}

#[derive(Subcommand)]
enum Mode {
    Server {
        #[arg(short, long, default_value = "127.0.0.1:8080")]
        addr: String,
    },
    Client {
        #[arg(short, long, default_value = "127.0.0.1:8080")]
        addr: String,
        #[arg(short, long)]
        username: Option<String>,
    },
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let cli = Cli::parse();

    match cli.mode {
        Mode::Server { addr } => run_server(addr).await?,
        Mode::Client { addr, username } => run_client(addr, username).await?,
    }

    Ok(())
}

async fn run_server(addr: String) -> Result<(), Box<dyn Error>> {
    let listener = TcpListener::bind(&addr).await?;
    println!("Server listening at {}", addr);

    type Tx = mpsc::UnboundedSender<String>;
    let clients = Arc::new(Mutex::new(HashMap::<usize, Tx>::new()));
    let mut id_counter: usize = 0;

    loop {
        let (socket, peer_addr) = listener.accept().await?;
        println!("Client connected: {}", peer_addr);

        let (reader, writer) = socket.into_split();
        let reader = BufReader::new(reader);
        let mut lines = reader.lines();

        let (tx, mut rx) = mpsc::unbounded_channel::<String>();

        let client_id = {
            let mut lock = clients.lock().unwrap();
            id_counter += 1;
            let id = id_counter;
            lock.insert(id, tx);
            id
        };

        let clients_for_read = Arc::clone(&clients);
        let mut writer = BufWriter::new(writer);

        tokio::spawn(async move {
            // writer task: send broadcast messages to this client
            while let Some(msg) = rx.recv().await {
                if let Err(e) = writer.write_all(msg.as_bytes()).await {
                    eprintln!("Send error to client {}: {}", client_id, e);
                    break;
                }
                if let Err(e) = writer.write_all(b"\n").await {
                    eprintln!("Send error newline to client {}: {}", client_id, e);
                    break;
                }
                if let Err(e) = writer.flush().await {
                    eprintln!("Flush error to client {}: {}", client_id, e);
                    break;
                }
            }
            let mut lock = clients_for_read.lock().unwrap();
            lock.remove(&client_id);
            println!("Client writer dropped: {}", client_id);
        });

        let clients_for_broadcast = Arc::clone(&clients);
        tokio::spawn(async move {
            while let Ok(msg) = lines.next_line().await {
                let Some(msg) = msg else { break; };
                let text = msg.trim().to_owned();
                if text.is_empty() {
                    continue;
                }

                println!("Received from {}: {}", peer_addr, text);

                let lock = clients_for_broadcast.lock().unwrap();
                for (_id, tx_client) in lock.iter() {
                    let _ = tx_client.send(text.clone());
                }
            }

            let mut lock = clients_for_broadcast.lock().unwrap();
            lock.remove(&client_id);
            println!("Client disconnected: {}", peer_addr);
        });
    }
}

fn get_username(provided: Option<String>) -> String {
    if let Some(name) = provided {
        if !name.trim().is_empty() {
            return name;
        }
    }

    if let Ok(name) = env::var("USER") {
        if !name.trim().is_empty() {
            return name;
        }
    }
    if let Ok(name) = env::var("USERNAME") {
        if !name.trim().is_empty() {
            return name;
        }
    }

    whoami::username()
}

async fn run_client(addr: String, username_arg: Option<String>) -> Result<(), Box<dyn Error>> {
    let username = get_username(username_arg);
    println!("Connecting to {} as '{}'...", addr, username);

    let username_for_send = username.clone();
    let username_for_highlight = username.clone();

    let stream = TcpStream::connect(&addr).await?;
    let (reader, writer) = stream.into_split();

    let mut socket_reader = BufReader::new(reader).lines();
    let mut socket_writer = BufWriter::new(writer);

    let (stdin_tx, mut stdin_rx) = mpsc::unbounded_channel::<String>();

    tokio::spawn(async move {
        let stdin = tokio::io::stdin();
        let mut stdin_reader = BufReader::new(stdin).lines();
        while let Ok(line_opt) = stdin_reader.next_line().await {
            let Some(line) = line_opt else { break; };
            let msg = line.trim();
            if msg.is_empty() {
                continue;
            }
            let full = format!("{}: {}", username_for_send, msg);
            let _ = stdin_tx.send(full);
        }
    });

    let username_clone = username_for_highlight;
    let write_task = tokio::spawn(async move {
        while let Some(message) = stdin_rx.recv().await {
            if let Err(e) = socket_writer.write_all(message.as_bytes()).await {
                eprintln!("Error sending to server: {}", e);
                break;
            }
            if let Err(e) = socket_writer.write_all(b"\n").await {
                eprintln!("Error sending newline: {}", e);
                break;
            }
            if let Err(e) = socket_writer.flush().await {
                eprintln!("Error flushing: {}", e);
                break;
            }
        }
    });

    let read_task = tokio::spawn(async move {
        while let Ok(line_opt) = socket_reader.next_line().await {
            let Some(line) = line_opt else { break; };
            let text = line.trim();
            if text.is_empty() {
                continue;
            }
            if text.contains(&format!("@{}", username_clone)) {
                println!("{}", text.bold().bright_yellow());
            } else {
                println!("{}", text);
            }
        }
    });

    let _ = tokio::try_join!(write_task, read_task);

    println!("Disconnected from server");
    Ok(())
}
