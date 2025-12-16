use taskdb::JobState;

fn main() {
    let status = JobState::Running;
    println!(
        "JobState: {:?} {:?} {:?}",
        JobState::Running,
        JobState::Done,
        JobState::Failed
    );

    println!(
        "JobState.to_string(): {:?} {:?} {:?}",
        JobState::Running.to_string(),
        JobState::Done.to_string(),
        JobState::Failed.to_string()
    );
}
