import asyncio
import yaml
import time
import json
import logging
import sys
from datetime import datetime
from enum import Enum
from typing import List, Dict, Optional

# --- Configuration & Logging Setup ---

class LogLevel(str, Enum):
    INFO = "INFO"
    ERROR = "ERROR"
    WARNING = "WARNING"

class JobEvent(str, Enum):
    SCHEDULER_START = "SCHEDULER_START"
    JOB_DUE = "JOB_DUE"
    JOB_START = "JOB_START"
    JOB_SUCCESS = "JOB_SUCCESS"
    JOB_FAILURE = "JOB_FAILURE"
    JOB_WAITING = "JOB_WAITING"
    DEPENDENCY_ERROR = "DEPENDENCY_ERROR"
    CONFIG_ERROR = "CONFIG_ERROR"

def json_logger(level: LogLevel, event: JobEvent, message: str, job_name: str = None):
    """Prints structured JSON logs to stdout."""
    log_entry = {
        "timestamp": datetime.now().isoformat(),
        "level": level.value,
        "event": event.value,
        "message": message
    }
    if job_name:
        log_entry["job_name"] = job_name
    
    # strictly print JSON to stdout
    print(json.dumps(log_entry))
    sys.stdout.flush()

# --- Job Class & State Management ---

class JobState(Enum):
    IDLE = 0       # Waiting for interval timer
    PENDING = 1    # Due to run, waiting for dependencies or slot
    RUNNING = 2    # Currently executing
    COMPLETED = 3  # Finished successfully in the current cycle
    FAILED = 4     # Failed in the current cycle

class Job:
    def __init__(self, config: dict):
        self.name = config.get('name')
        self.command = config.get('command')
        self.interval = config.get('interval')
        self.dependencies = config.get('dependencies', [])
        
        # State tracking
        self.last_run_time = 0
        self.state = JobState.IDLE
        self.current_cycle_id = None # Tracks the specific run instance

    def is_due(self, current_time):
        return current_time >= (self.last_run_time + self.interval)

# --- Core Scheduler Engine ---

class Scheduler:
    def __init__(self, config_file: str):
        self.config_file = config_file
        self.jobs: Dict[str, Job] = {}
        self.running = True

    def load_config(self):
        """Parses YAML and validates job definitions."""
        try:
            with open(self.config_file, 'r') as f:
                data = yaml.safe_load(f)
            
            if not data or 'jobs' not in data:
                raise ValueError("YAML must contain a 'jobs' list.")

            for job_conf in data['jobs']:
                # Validation
                if not all(k in job_conf for k in ('name', 'command', 'interval')):
                    json_logger(LogLevel.ERROR, JobEvent.CONFIG_ERROR, f"Job missing required fields: {job_conf}")
                    continue
                
                job = Job(job_conf)
                self.jobs[job.name] = job
            
            json_logger(LogLevel.INFO, JobEvent.SCHEDULER_START, f"Loaded {len(self.jobs)} jobs.")

        except FileNotFoundError:
            json_logger(LogLevel.ERROR, JobEvent.CONFIG_ERROR, "jobs.yml file not found.")
            sys.exit(1)
        except yaml.YAMLError as e:
            json_logger(LogLevel.ERROR, JobEvent.CONFIG_ERROR, f"Error parsing YAML: {str(e)}")
            sys.exit(1)
        except Exception as e:
            json_logger(LogLevel.ERROR, JobEvent.CONFIG_ERROR, f"Unexpected error: {str(e)}")
            sys.exit(1)

    async def execute_job(self, job: Job):
        """Runs the shell command asynchronously."""
        job.state = JobState.RUNNING
        json_logger(LogLevel.INFO, JobEvent.JOB_START, f"Executing command: {job.command}", job_name=job.name)

        try:
            # Create subprocess
            proc = await asyncio.create_subprocess_shell(
                job.command,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE
            )

            stdout, stderr = await proc.communicate()
            
            # Update state based on return code
            if proc.returncode == 0:
                job.state = JobState.COMPLETED
                job.last_run_time = time.time()
                json_logger(LogLevel.INFO, JobEvent.JOB_SUCCESS, "Job completed successfully", job_name=job.name)
            else:
                job.state = JobState.FAILED
                job.last_run_time = time.time() # Even if failed, we mark run time so it waits for next interval
                error_msg = stderr.decode().strip() or "Unknown error"
                json_logger(LogLevel.ERROR, JobEvent.JOB_FAILURE, f"Exit Code: {proc.returncode}. Error: {error_msg}", job_name=job.name)

        except Exception as e:
            job.state = JobState.FAILED
            json_logger(LogLevel.ERROR, JobEvent.JOB_FAILURE, f"Execution exception: {str(e)}", job_name=job.name)

    async def run(self):
        """Main Loop: Checks intervals, resolves dependencies, triggers execution."""
        self.load_config()
        
        while self.running:
            current_time = time.time()

            # 1. Identify DUE jobs (Start of a cycle)
            for name, job in self.jobs.items():
                if job.state == JobState.IDLE or (job.state in [JobState.COMPLETED, JobState.FAILED]):
                    if job.is_due(current_time):
                        job.state = JobState.PENDING
                        json_logger(LogLevel.INFO, JobEvent.JOB_DUE, "Job is due for execution", job_name=job.name)

            # 2. Process PENDING jobs
            # We iterate a copy of items to allow for async task creation without locking issues
            for name, job in self.jobs.items():
                if job.state == JobState.PENDING:
                    can_run = True
                    waiting_reason = ""

                    # Check Dependencies
                    for dep_name in job.dependencies:
                        if dep_name not in self.jobs:
                            json_logger(LogLevel.ERROR, JobEvent.CONFIG_ERROR, f"Dependency '{dep_name}' not found", job_name=job.name)
                            job.state = JobState.FAILED
                            can_run = False
                            break
                        
                        dep_job = self.jobs[dep_name]

                        # Logic:
                        # If dependency is PENDING or RUNNING -> Wait
                        # If dependency FAILED -> Abort
                        # If dependency IDLE -> Wait if it hasn't run recently enough? 
                        # For this basic scheduler, we enforce that dependencies must have completed successfully
                        # and aren't currently queued.
                        
                        if dep_job.state in [JobState.PENDING, JobState.RUNNING]:
                            can_run = False
                            waiting_reason = f"Waiting for {dep_name}"
                            break
                        
                        if dep_job.state == JobState.FAILED:
                            can_run = False
                            job.state = JobState.IDLE # Skip this cycle if dependency failed
                            # Mark last run time to prevent immediate retry loop
                            job.last_run_time = time.time() 
                            json_logger(LogLevel.WARNING, JobEvent.DEPENDENCY_ERROR, f"Skipping because dependency {dep_name} failed", job_name=job.name)
                            break
                        
                    if can_run:
                        # Schedule the task on the event loop
                        asyncio.create_task(self.execute_job(job))

            # 3. Prevent tight loop
            await asyncio.sleep(1)

if __name__ == "__main__":
    scheduler = Scheduler("jobs.yml")
    try:
        # Python 3.7+ entry point
        asyncio.run(scheduler.run())
    except KeyboardInterrupt:
        json_logger(LogLevel.INFO, JobEvent.SCHEDULER_START, "Scheduler stopped by user.")