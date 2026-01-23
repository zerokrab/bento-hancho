use anyhow::{Result, anyhow};

const WORKER_COMPOSE_FILE: &str = "tests/compose/worker-compose.yml";
const MANAGER_COMPOSE_FILE: &str = "tests/compose/manager-compose.yml";

pub struct DockerComposeInstance {
    project_name: String,
    compose_file: String,
    env_vars: Vec<(String, String)>,
}

impl DockerComposeInstance {
    pub fn new(project_name: &str, compose_file: &str, env_vars: Vec<(String, String)>) -> Self {
        Self {
            project_name: project_name.to_string(),
            compose_file: compose_file.to_string(),
            env_vars,
        }
    }

    pub async fn up(&self, args: &[&str]) -> Result<()> {
        let status = tokio::process::Command::new("docker")
            .args(&[
                "compose",
                "-f",
                &self.compose_file,
                "-p",
                &self.project_name,
                "up",
            ])
            .args(args)
            .envs(self.env_vars.clone())
            .status()
            .await?;

        match status.success() {
            true => {
                tracing::info!("Started docker compose for {}", self.project_name);
                Ok(())
            }
            false => Err(anyhow!("Failed to start docker compose")),
        }
    }

    pub fn wait(&self, container_name: &str) {
        tracing::info!("Waiting for docker container {} to exit", container_name);
        let _ = std::process::Command::new("docker")
            .args(&[
                "compose",
                "-f",
                &self.compose_file,
                "-p",
                &self.project_name,
                "wait",
                container_name,
            ])
            .output();
    }

    pub fn print_logs(&self, container_name: &str) -> Result<()> {
        let out = std::process::Command::new("docker")
            .args(&[
                "compose",
                "-f",
                &self.compose_file,
                "-p",
                &self.project_name,
                "logs",
                container_name,
            ])
            .output()?;

        println!("\n================================================================");
        println!(
            "Running `docker compose logs` for container `{}`...",
            &container_name
        );
        println!("================================================================");
        print!("{}", String::from_utf8_lossy(&out.stdout));

        Ok(())
    }

    pub fn ps(&self) -> Result<()> {
        let out = std::process::Command::new("docker")
            .args(&[
                "compose",
                "-f",
                &self.compose_file,
                "-p",
                &self.project_name,
                "ps",
            ])
            .output()?;

        println!("\n*****************************************************");
        println!("Running `docker compose ps` for {}:", self.project_name);
        println!("*****************************************************");
        print!("{}\n", String::from_utf8_lossy(&out.stdout));

        Ok(())
    }

    pub fn down(&self) -> Result<()> {
        std::process::Command::new("docker")
            .args(&[
                "compose",
                "-f",
                &self.compose_file,
                "-p",
                &self.project_name,
                "down",
                "-v",
            ])
            .status()?;

        Ok(())
    }

    pub fn kill_container(&self, container_name: &str) -> Result<()> {
        std::process::Command::new("docker")
            .args(&[
                "compose",
                "-f",
                &self.compose_file,
                "-p",
                &self.project_name,
                "kill",
                container_name,
            ])
            .status()?;

        Ok(())
    }
}

pub struct WorkerDockerCompose {
    instance: DockerComposeInstance,
    print_logs: bool,
}

impl WorkerDockerCompose {
    pub fn new(
        name: &str,
        postgres_port: u32,
        rest_api_port: u32,
        valkey_port: u32,
        gpu_id: u32,
        print_logs: bool,
    ) -> Self {
        let env_vars = vec![
            ("WORKER_NAME".to_string(), name.to_string()),
            ("POSTGRES_PORT".to_string(), postgres_port.to_string()),
            ("REST_API_PORT".to_string(), rest_api_port.to_string()),
            ("VALKEY_PORT".to_string(), valkey_port.to_string()),
            ("GPU_ID".to_string(), gpu_id.to_string()),
        ];

        let instance = DockerComposeInstance::new(name, WORKER_COMPOSE_FILE, env_vars);

        Self {
            instance,
            print_logs,
        }
    }

    pub async fn up(&self) -> Result<()> {
        self.instance
            .up(&["--renew-anon-volumes", "--wait", "--force-recreate"])
            .await?;

        self.instance.ps()
    }

    pub fn down(&self) -> Result<()> {
        self.instance.down()?;

        Ok(())
    }
}

impl Drop for WorkerDockerCompose {
    fn drop(&mut self) {
        if self.print_logs {
            self.instance.print_logs(&"rest_api").unwrap();
        }
        let _ = self.instance.down();
    }
}

pub struct ManagerDockerCompose {
    instance: DockerComposeInstance,
    print_logs: bool,
}

impl ManagerDockerCompose {
    pub fn new(print_logs: bool) -> Self {
        let instance =
            DockerComposeInstance::new("hancho-test-manager", MANAGER_COMPOSE_FILE, Vec::new());
        Self {
            instance,
            print_logs,
        }
    }

    pub async fn up(&self) -> Result<()> {
        self.instance
            .up(&[
                "--renew-anon-volumes",
                "--wait",
                "--force-recreate",
                "--build",
            ])
            .await
    }

    pub async fn down(&self) -> Result<()> {
        self.instance.down()
    }
}

impl Drop for ManagerDockerCompose {
    fn drop(&mut self) {
        if self.print_logs {
            self.instance.print_logs(&"hancho").unwrap();
        }
        let _ = self.instance.down();
    }
}

pub async fn setup_docker_worker(id: u32, print_logs: bool) -> Result<WorkerDockerCompose> {
    let worker = WorkerDockerCompose::new(
        &format!("worker{id}"),
        5400 + id,
        8080 + id,
        6370 + id,
        id - 1,
        print_logs,
    );
    worker.up().await?;
    Ok(worker)
}

pub async fn setup_docker_manager(print_logs: bool) -> Result<ManagerDockerCompose> {
    let manager = ManagerDockerCompose::new(print_logs);
    manager.up().await?;

    manager.instance.wait("minio-create-bucket");

    manager.instance.ps()?;

    Ok(manager)
}
