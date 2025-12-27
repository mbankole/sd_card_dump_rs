extern crate chrono;
use std::{
    arch::x86_64::_MM_PERM_CBAD,
    collections::HashMap,
    fs::{self, read_dir},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    thread::{self, Thread},
};

use chrono::{DateTime, Local, Utc};
use std::cell::RefCell;
use std::collections::HashSet;
use std::string;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::mpsc;
use std::sync::mpsc::{Receiver, Sender};
use std::thread::available_parallelism;
use std::time::SystemTime;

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

fn main() {
    let path = "/run/media/mbankole/EOS_DIGITAL/DCIM/100CANON";

    let out_path = "/home/mbankole/test_folder";

    let files = read_files(path).expect("Error reading files in directory");

    print!("{} Files\n", files.iter().len());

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
            let new_folder_path = String::from(format!("{}/{}", out_path, date_string));
            let new_date_data = DateInfo {
                filecount: 1,
                file_paths: Vec::from([file]),
                out_path: PathBuf::from(new_folder_path),
            };
            dates_map.insert(date_string, new_date_data);
        }
        data_bytes += meta.size();
        // print!("{:?}\n", dates_map);
    }
    // print!("{:?}\n", dates);
    // print!("{} bytes\n", data_bytes);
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

    // make all the operations we're going to do, as well as make the folders
    let mut operations = vec![];
    for date_data in dates_map.values() {
        fs::create_dir_all(&date_data.out_path).expect("Failed to create output folder");
        println!("Created {:?}", date_data.out_path.to_str().expect("Fail"));
        for file_path in &date_data.file_paths {
            let file_name = file_path.as_path().file_name().expect("fail");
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
    println!("Created {} operations", operations.len());
    let num_threads = available_parallelism().unwrap().get();
    let mut num_copied = 0;
    println!("Dispatching across {} threads", num_threads);

    let (tx_stat, rx_stat): (Sender<i32>, Receiver<i32>) = mpsc::channel();
    let (tx_op, rx_op): (Sender<Operation>, Receiver<Operation>) = mpsc::channel();

    let rx_op_mut = Arc::new(Mutex::new(rx_op));

    let mut handles = vec![];

    for i in 0..num_threads {
        let thread_tx_stat = tx_stat.clone();
        let thread_rx_op = Arc::clone(&rx_op_mut);

        handles.push(thread::spawn(move || {
            loop {
                let get_lock = thread_rx_op.lock();
                if get_lock.is_ok() {
                    let msg = get_lock.unwrap().recv();
                    if msg.is_ok() {
                        let op = msg.unwrap();
                        // println!(
                        //     "thread {} got job {} to copy {:?} to {:?}",
                        //     i,
                        //     op.index,
                        //     op.in_path.to_str(),
                        //     op.out_path.to_str()
                        // );
                        fs::copy(op.in_path, op.out_path).expect("Failed to copy");
                        thread_tx_stat.send(i as i32).expect("Fail");
                    } else {
                        break;
                    }
                } else {
                    break;
                }
            }
        }));
        // println!("Created thread {}", i);
    }

    drop(tx_stat);

    for op in operations {
        tx_op.send(op).expect("fail");
    }
    drop(tx_op);

    for hit in rx_stat {
        num_copied += 1;
    }
    println!("Copied {} files", num_copied);
    // for handle in handles {
    //     handle.join().expect("Failed to wait for worker to finish")
    // }
}

fn sizeof_fmt(num: u64) -> String {
    let magnitude = num.ilog(1024) as i32;
    let dec = num as f64 / 1024.0f64.powi(magnitude);
    let suffixes = ["", "KiB", "MiB", "GiB", "TiB", "PiB", "EiB", "ZiB"];
    format!("{0:.2} {1}", dec, suffixes[magnitude as usize])
}

/*
 * def sizeof_fmt(num, suffix='B'):
 *   magnitude = int(math.floor(math.log(num, 1024)))
 *   val = num / math.pow(1024, magnitude)
 *   if magnitude > 7:
 *       return '{:.1f}{}{}'.format(val, 'Yi', suffix)
 *   return '{:3.1f}{}{}'.format(val, ['', 'Ki', 'Mi', 'Gi', 'Ti', 'Pi', 'Ei', 'Zi'][magnitude], suffix)
 */

fn read_files(path: impl AsRef<Path>) -> std::io::Result<Vec<PathBuf>> {
    let mut buf = vec![];
    let entries = read_dir(path)?;

    for entry in entries {
        let entry = entry?;
        // print!("{:?}\n", entry.file_name());
        let meta = entry.metadata()?;
        if meta.is_file() {
            buf.push(entry.path());
            // print!("{:?}\n", entry.file_name());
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
