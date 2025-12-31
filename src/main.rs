use std::{
    collections::HashMap,
    fs::{self, read_dir},
    io::{self, Write},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    process::exit,
    sync::{
        Arc, Mutex, mpsc,
        mpsc::{Receiver, Sender},
    },
    thread,
    thread::available_parallelism,
    time::SystemTime,
};

use chrono::{DateTime, Utc};
use config_file::FromConfigFile;
use serde::Deserialize;

#[derive(Debug)]
pub struct DateInfo {
    pub filecount: usize,
    file_paths: Vec<PathBuf>,
    out_path: PathBuf,
}

#[derive(Debug)]
pub struct Operation {
    index: i32,
    in_path: PathBuf,
    out_path: PathBuf,
}

#[derive(Debug, Deserialize)]
struct Config {
    search_path: PathBuf,
    destination_path: PathBuf,
    source_folder_list: String,
}

fn main() {
    let config = Config::from_config_file("./config.toml").unwrap();

    let source_folder_names = config.source_folder_list.split(",").collect::<Vec<&str>>();

    let source_folders = search_folders(config.search_path, &source_folder_names)
        .expect("Error searching for input folders");

    if source_folders.len() == 0 {
        println!("No source folder candidates found");
        exit(0);
    }

    println!("Found the following source candidates:");

    for i in 0..source_folders.len() {
        println!("[{:?}] {:?}", i, source_folders[i]);
    }

    print!("Select a source folder (default 0): ");

    io::stdout().flush().expect("Failed to flush output");
    let mut input = String::new();
    io::stdin()
        .read_line(&mut input)
        .expect("Failed to read line");

    let trimmed_input = input.trim();
    let mut selection: usize = 0;
    if input.len() > 0 {
        selection = trimmed_input.parse::<usize>().unwrap();
    }

    let path = source_folders[selection].clone();

    let out_path = config.destination_path;

    let files = read_files(path).expect("Error reading files in directory");

    let mut data_bytes = 0;

    let mut dates_map: HashMap<String, DateInfo> = HashMap::new();

    for file in files.clone() {
        let meta = file.metadata().expect("Failed to read metadata");
        let created_dt = DateTime::<Utc>::from_timestamp_secs(get_sys_time_in_secs(
            meta.created().expect("Failed to read created time"),
        ))
        .expect("Failed to parse datetime");

        let date_string: String = created_dt.date_naive().to_string();

        if dates_map.contains_key(&date_string) {
            let date_data: &mut DateInfo = dates_map.get_mut(&date_string).expect("Date not found");
            date_data.filecount += 1;
            date_data.file_paths.push(file);
        } else {
            let new_folder_path = String::from(format!(
                "{}/{}",
                out_path.to_str().expect("msg"),
                date_string
            ));
            let new_date_data = DateInfo {
                filecount: 1,
                file_paths: Vec::from([file]),
                out_path: PathBuf::from(new_folder_path),
            };
            dates_map.insert(date_string, new_date_data);
        }
        data_bytes += meta.size();
    }
    print!(
        "About to copy {} files ({}) into the following folders:\n",
        files.len(),
        sizeof_fmt(data_bytes)
    );
    for date in dates_map.keys() {
        let date_data: &DateInfo = dates_map.get(date).expect("Date not found");
        let folder_exists = fs::exists(&date_data.out_path).expect("Fail");
        print!(
            "{}, {} file{}, {}\n",
            date_data.out_path.to_str().expect("Fail"),
            date_data.filecount,
            if date_data.filecount > 1 { "s" } else { "" },
            if folder_exists {
                "(Already Exists)"
            } else {
                ""
            },
        );
    }
    // check if the user wants to fo this
    print!("Continue? (y):");
    io::stdout().flush().expect("Failed to flush output");
    let mut input = String::new();
    io::stdin()
        .read_line(&mut input)
        .expect("Failed to read line");
    if input.len() < 1 || input.to_ascii_lowercase().chars().nth(0).expect("msg") != 'y' {
        exit(0);
    }
    // make all the operations we're going to do, as well as make the folders
    let mut operations = vec![];
    for date_data in dates_map.values() {
        fs::create_dir_all(&date_data.out_path).expect("Failed to create output folder");
        println!("Created {}", date_data.out_path.to_str().expect("Fail"));
        for file_path in &date_data.file_paths {
            let file_name = file_path.as_path().file_name().expect("Fail");
            operations.push(Operation {
                index: operations.len() as i32,
                in_path: PathBuf::from(file_path),
                out_path: PathBuf::from(format!(
                    "{}/{}",
                    &date_data.out_path.to_str().expect(""),
                    file_name.to_str().expect("msg")
                )),
            });
        }
    }

    let num_threads = available_parallelism().unwrap().get();
    let mut num_copied = 0;
    println!("Dispatching across {} threads", num_threads);

    let (tx_stat, rx_stat): (Sender<i32>, Receiver<i32>) = mpsc::channel();
    let (tx_op, rx_op): (Sender<Operation>, Receiver<Operation>) = mpsc::channel();

    let rx_op_mut = Arc::new(Mutex::new(rx_op));

    let mut handles = vec![];

    for _i in 0..num_threads {
        let thread_tx_stat = tx_stat.clone();
        let thread_rx_op = Arc::clone(&rx_op_mut);

        handles.push(thread::spawn(move || {
            loop {
                let get_lock = thread_rx_op.lock();
                if get_lock.is_ok() {
                    let msg = get_lock.unwrap().recv();
                    if msg.is_ok() {
                        let op = msg.unwrap();
                        fs::copy(op.in_path, op.out_path).expect("Failed to copy in worker thread");
                        thread_tx_stat
                            .send(op.index as i32)
                            .expect("Failed to send worker status update");
                    } else {
                        break;
                    }
                } else {
                    break;
                }
            }
        }));
    }

    drop(tx_stat);

    for op in operations {
        tx_op.send(op).expect("failed to dispatch operation");
    }
    drop(tx_op);

    print!("Copying...0%");
    io::stdout().flush().expect("Failed to flush output");

    for _status in rx_stat {
        num_copied += 1;
        for i in 1..10 {
            if num_copied == (files.len() as f32 * (0.1 * i as f32)) as i32 {
                print!("\rCopying...{}0%", i);
                io::stdout().flush().expect("Failed to flush output");
            }
        }
    }
    println!("\rCopying...100%");
    println!("Copied {} files", num_copied);
}

fn sizeof_fmt(num: u64) -> String {
    let magnitude = num.ilog(1024) as i32;
    let dec = num as f64 / 1024.0f64.powi(magnitude);
    let suffixes = ["B", "KiB", "MiB", "GiB", "TiB", "PiB", "EiB", "ZiB"];
    format!("{0:.2} {1}", dec, suffixes[magnitude as usize])
}

fn read_files(path: impl AsRef<Path>) -> std::io::Result<Vec<PathBuf>> {
    let mut buf = vec![];
    let entries = read_dir(path)?;

    for entry in entries {
        let entry = entry?;
        let meta = entry.metadata()?;
        if meta.is_file() {
            buf.push(entry.path());
        }
    }
    Ok(buf)
}

fn search_folders(path: impl AsRef<Path>, names: &Vec<&str>) -> std::io::Result<Vec<PathBuf>> {
    let mut buf = vec![];
    let entries = read_dir(path)?;
    for entry in entries {
        let entry = entry?;
        let meta = entry.metadata()?;
        if meta.is_dir() {
            let dir_name = entry.file_name();
            for option in names {
                if dir_name.eq_ignore_ascii_case(option) {
                    buf.push(entry.path());
                }
            }

            // only recurse if we have made it here without any matches
            if buf.len() == 0 {
                let deeper = search_folders(entry.path(), names).expect("msg");
                for path in deeper {
                    buf.push(path);
                }
            }
        }
    }
    Ok(buf)
}

fn get_sys_time_in_secs(sys_time: SystemTime) -> i64 {
    match sys_time.duration_since(SystemTime::UNIX_EPOCH) {
        Ok(n) => n.as_secs() as i64,
        Err(_) => panic!("SystemTime before UNIX EPOCH!"),
    }
}
