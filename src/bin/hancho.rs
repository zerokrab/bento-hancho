use taskdb::JobState;

fn main() {
    let status = JobState::Running;
    println!(
        "{:?} {:?} {:?}",
        JobState::Running.to_string(),
        JobState::Done.to_string(),
        JobState::Failed.to_string()
    );
}
