use tokio::net::{TcpListener, TcpStream};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::RwLock;
use std::collections::HashMap;
use std::sync::Arc;

type Users = Arc<RwLock<HashMap<String, tokio::sync::mpsc::UnboundedSender<String>>>>;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("server running on 127.0.0.1:8080");

    let users: Users = Arc::new(RwLock::new(HashMap::new()));
    
    loop {
        let (socket, _) = listener.accept().await?;
        let users = users.clone();
        
        tokio::spawn(async move {
            handle_client(socket, users).await;
        });
    }
}

async fn handle_client(socket: TcpStream, users: Users) {
    let (reader, mut writer) = socket.into_split();
    let mut buf_reader = BufReader::new(reader);
    let mut line = String::new();
    
    let _ = writer.write_all(b"Enter Username: ").await;
    
    if buf_reader.read_line(&mut line).await.is_ok() {
        let username = line.trim().to_string();
        line.clear();
        
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        
        users.write().await.insert(username.clone(), tx);
        
        let _ = writer.write_all(b"Welcome to the chat!\n").await;
        
        // spawn thread for user
        let users_clone = users.clone();
        let username_clone = username.clone();
        tokio::spawn(async move {
            loop {
                if buf_reader.read_line(&mut line).await.is_ok() {
                    let message = line.trim();
                    if message.is_empty() { continue; }
                    
                    let full_message = format!("{}: {}", username_clone, message);
                    
                    // broadcast
                    let user_map = users_clone.read().await;
                    for (name, sender) in user_map.iter() {
                        if name != &username_clone {
                            let _ = sender.send(full_message.clone());
                        }
                    }
                    drop(user_map);
                    
                    line.clear();
                } else {
                    break;
                }
            }
            
            // on disconnect
            users_clone.write().await.remove(&username_clone);
        });
        
        // outgoing to client
        while let Some(msg) = rx.recv().await {
            if writer.write_all(msg.as_bytes()).await.is_ok() {
                if writer.write_all(b"\n").await.is_err() {
                    break;
                }
            } else {
                break;
            }
        }
    }
}


