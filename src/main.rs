use clap::{Parser, Subcommand};
use colored::*;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::broadcast,
};

#[derive(Parser)]
#[command(name = "ChatApp")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    Server {
        #[arg(short, long, default_value_t = 8080)]
        port: u16,
    },
    Client {
        #[arg(short, long, default_value = "127.0.0.1:8080")]
        address: String,
        #[arg(short, long)]
        username: String,
    },
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();

    match cli.command {
        Commands::Server { port } => run_server(port).await?,
        Commands::Client { address, username } => run_client(address, username).await?,
    }

    Ok(())
}

async fn run_server(port: u16) -> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind(format!("0.0.0.0:{}", port)).await?;
    println!("Сервер запущен на порту: {}", port);

    let (tx, _rx) = broadcast::channel(100);

    loop {
        let (mut socket, addr) = listener.accept().await?;
        println!("Подключен клиент: {}", addr);

        let tx = tx.clone();
        let mut rx = tx.subscribe();

        tokio::spawn(async move {
            let (reader, mut writer) = socket.split();
            let mut reader = BufReader::new(reader);
            let mut line = String::new();

            loop {
                tokio::select! {
                    result = reader.read_line(&mut line) => {
                        if result.unwrap_or(0) == 0 { break; }
                        tx.send(line.clone()).unwrap();
                        line.clear();
                    }
                    result = rx.recv() => {
                        let msg = result.unwrap();
                        writer.write_all(msg.as_bytes()).await.unwrap();
                    }
                }
            }
        });
    }
}

async fn run_client(address: String, username: String) -> Result<(), Box<dyn std::error::Error>> {
    let mut socket = TcpStream::connect(&address).await?;
    println!("Подключено к {}", address);

    let (reader, mut writer) = socket.split();
    let mut reader = BufReader::new(reader);
    let (input_tx, mut input_rx) = tokio::sync::mpsc::channel(10);
    
    tokio::spawn(async move {
        let stdin = tokio::io::stdin();
        let mut reader = BufReader::new(stdin);
        let mut line = String::new();
        while reader.read_line(&mut line).await.unwrap() > 0 {
            input_tx.send(line.clone()).await.unwrap();
            line.clear();
        }
    });

    loop {
        let mut line = String::new();
        
        tokio::select! {
            result = reader.read_line(&mut line) => {
                if result.unwrap_or(0) == 0 { break; }
                
                let msg = line.trim();
                if msg.contains(&format!("@{}", username)) {
                    println!("{}", msg.green().bold());
                } else {
                    println!("{}", msg);
                }
            }
            Some(msg) = input_rx.recv() => {
                let formatted_msg = format!("{}: {}", username, msg);
                writer.write_all(formatted_msg.as_bytes()).await?;
            }
        }
    }

    Ok(())
}
