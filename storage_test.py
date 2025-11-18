from bioblend.galaxy import GalaxyInstance
from datetime import datetime, timezone
from pprint import pprint
import yaml
import random
import argparse
import logging
import os
import time
from contextlib import contextmanager

@contextmanager
def timer():
    start = time.time()
    elapsed = None  # Initialize elapsed time variable
    try:
        yield lambda: elapsed  # Yield a function to get elapsed time
    finally:
        end = time.time()
        elapsed = round(end - start, 2)


from bioblend.galaxy.datasets import DatasetClient as bioblend_DatasetClient
from bioblend.galaxy.histories import HistoryClient as bioblend_HistoryClient

from bioblend import (
    NotReady,
    wait_on,
    ConnectionError,
)

GALAXY_URL = 'https://usegalaxy.org.au'

building_block_history_filename = 'building_block_history.yml'

default_test_types = [
            "cutadapt",
            "fasta_stats",
            "download",
        ]
default_file_sizes = [2, 4, 6, 8, 10]

with open('user_info.yml') as handle:
    user_info = yaml.safe_load(handle).get('users')

seed_user = [user_info[u] for u in user_info if user_info[u].get('seed') == True][0]

class DatasetClient(bioblend_DatasetClient):
    def rename_dataset(self, dataset_id, new_name):
        url = self._make_url(dataset_id)
        payload = {"name": new_name}
        return self.gi.datasets._put(url=url, payload=payload)
        # self.put(self._url(), {'name': new_name})


class HistoryClient(bioblend_HistoryClient):
    def share_with_users(self, object_id, user_ids):
        """ """
        # print(object_id)
        # print(self._make_url(object_id))
        url = f"{self._make_url(object_id)}/share_with_users"
        payload = {"user_ids": user_ids}
        return self._put(url=url, payload=payload)


# fasta_dataset_id = "a6e389a98c2d1678e7ff1b9b537ad9a4" #human data initially used
fasta_dataset_id = "a6e389a98c2d16780f5b4e82cd2fe64e"
NUM_READS_FOR_1G = 4342000

def main():
    parser = argparse.ArgumentParser(description='Get file path from dataset id')
    parser.add_argument('--building_blocks', action='store_true', required=False, help='Create initial history of small datasets')
    parser.add_argument('--run_for_user', help='From prepared building block history, create datasets, fill cache, run jobs and download datasets for specified backend type (minio etc)')
    parser.add_argument('--share_history_id', help='Share history belonging to seed user with non-seed users')
    parser.add_argument('--download_dataset_id', help='Download a dataset as user in run_for_user')
    parser.add_argument('--run_cutadapt_on_dataset_id', help='Run cutadapt as user in run_for_user')
    parser.add_argument('--run_id', help='Identifier of test run')
    parser.add_argument('--log_file', help='Named log file')
    parser.add_argument(
        "--test_types",
        nargs="+",
        default=default_test_types,
        help="Types of tests to run (can be download, cutadapt, fasta_stats)",
    )
    parser.add_argument(
        "--file_sizes",
        nargs="+",
        type=int,
        default=default_file_sizes,
        help="File sizes: can be 2, 4, 6, 8, 10",
    )
    parser.add_argument(
        "--skip_jobs",
        action="store_true",
        help="Do not run jobs",
    )
    parser.add_argument(
        "--skip_fill",
        action="store_true",
        help="Do not run cache filling jobs",
    )

    args = parser.parse_args()

    datetime_utc = datetime.now(timezone.utc).strftime("%Y-%m-%d_%H:%M:%S")
    current_dir = os.getcwd()
    log_dir = os.path.join(current_dir, 'logs')
    if not os.path.exists(log_dir) or not os.path.isdir(log_dir):
        os.mkdir(log_dir)
    log_file = (
        os.path.join(log_dir, args.log_file) if args.log_file else os.path.join(log_dir, f"log_{datetime_utc}")
    )
    log = setup_global_logger(log_file)

    if args.building_blocks:
        runner = StorageTestRunner(log, user='seed_user')
        runner.make_building_block_history()

    elif args.share_history_id:
        runner = StorageTestRunner(log, user="seed_user")
        runner.share_with_nonseed_users(args.share_history_id)

    elif args.run_for_user:
        runner = StorageTestRunner(log, user=args.run_for_user)
        # for testing individual functions while writing this script, these helpers
        if args.download_dataset_id:
            download_time = runner.download_dataset(args.download_dataset_id, None, use_default_filename=True)
            print('Download time: ', download_time)
            return
        elif args.run_cutadapt_on_dataset_id:
            history = runner.galaxy_instance.histories.create_history('Testing cutadapt job')
            input_dataset = runner.galaxy_instance.histories.copy_dataset(
                history["id"], args.run_cutadapt_on_dataset_id
            )
            job_id, output_id = runner.run_cutadapt(
                history["id"],
                input_dataset["id"],
                output_name='cutadapt_test',
            )
            runner.wait_for_jobs([job_id])
            return
        # if we are not running helpers we run the storage tests
        runner.run_storage_tests_for_user(
            args.run_id, file_sizes=args.file_sizes, test_types=args.test_types, skip_jobs=args.skip_jobs, skip_fill=args.skip_fill
        )

class StorageTestRunner():
    def __init__(self, log, user):
        self.log = log
        if user == 'seed_user':
            name = [
                u for u in user_info if user_info[u].get("seed") == True
            ][0]
            self.user = user_info[name]
            self.user['name'] = name
        else:
            self.user = user_info[user]
            self.user["name"] = user

        self.galaxy_instance = GalaxyInstance(
            "https://usegalaxy.org.au", self.user["key"]
        )
        self.galaxy_instance.datasets = DatasetClient(self.galaxy_instance)
        self.galaxy_instance.histories = HistoryClient(self.galaxy_instance)
        self.test_filename = None

    def run_storage_tests_for_user(self, run_id, test_types, file_sizes, skip_jobs, skip_fill):
        user_dir = os.path.join(os.getcwd(), self.user["name"])
        if not os.path.exists(user_dir) or not os.path.isdir(user_dir):
            os.mkdir(user_dir)
        datetime_utc = datetime.now(timezone.utc).strftime("%Y-%m-%d_%H:%M:%S")
        if not run_id:
            run_id = f'run_{datetime_utc}'
        self.working_dir = os.path.join(user_dir, run_id)
        os.mkdir(self.working_dir)
        self.test_filename = os.path.join(self.working_dir, 'storage_test.yml')

        history_name = f"ST_test_history_{run_id}"
        storage_test_history = self.galaxy_instance.histories.create_history(
            name=history_name
        )
        sth_id = storage_test_history['id']

        datasets = {}
        pending_jobs = []

        with open(building_block_history_filename) as handle:
            building_block_history = yaml.safe_load(handle)

        # test_types = ["download", "cutadapt", "fasta_stats"]
        # file_sizes = [2, 4, 6, 8, 10]
        # test_types = args.test_types or [
        #     "cutadapt",
        #     "fasta_stats",
        #     "download",
        # ]
        # file_sizes = [2, 4, 6, 8, 10]
        # file_sizes = [2, 4, 6]
        # deep copy some datasets that will be used later for jobs/downloads
        # for x in ['download', 'cutadapt', 'fasta_stats']:
        for x in test_types:
            for y in file_sizes: # , 8, 10]
                input_dataset_id = building_block_history['datasets'][f'block_{y}G']
                cloned_dataset_name = f"{y}G_{x}"
                job_id, dataset_id = self.deep_copy_dataset_with_cat1(
                    sth_id, input_dataset_id, output_name=cloned_dataset_name
                )
                datasets[cloned_dataset_name] = dataset_id
                pending_jobs.append(job_id)

        self.wait_for_jobs(pending_jobs, message = "Cloning input datasets")

        # with open(os.path.join(working_dir, 'storage_test.yml')) as handle:
        #     yaml.safe_dump({'input_datasets': datasets})
        self.update_test_data({'input_datasets': datasets})

        if not skip_fill:
            self.create_junk_datasets(sth_id, num=16)
        else:
            self.log.info('Skipping creating files to fill cache')

        pending_jobs = []
        jobs = {}
        downloads = {}

        if skip_jobs:
            self.log.info("Skipping running jobs due to arg --skip_jobs")
            return

        for x in test_types:
            for y in file_sizes: # , 8, 10]
                dataset_key = f'{y}G_{x}'
                if x == 'cutadapt':
                    with timer() as get_elapsed_time:
                        job_id, output_id = self.run_cutadapt(
                            sth_id,
                            datasets[dataset_key],
                            output_name=f'{dataset_key}_output')
                        jobs[dataset_key] = {}
                        jobs[dataset_key]['job_id'] = job_id
                        pending_jobs = [job_id]
                        self.wait_for_jobs(pending_jobs, message=f'Running {x} for {y}G dataset', check=False)
                    elapsed_time = get_elapsed_time()
                    jobs[dataset_key]["time"] = elapsed_time
                    jobs[dataset_key]["state"] = self.get_job_state(job_id)
                    self.update_test_data({"jobs": jobs})

                elif x == 'download':
                    self.log.info(f'Running download of {dataset_key} dataset')
                    download_info = self.download_dataset(datasets[dataset_key], dataset_key)
                    downloads[dataset_key] = download_info
                    self.log.info(f"Download time: {download_info['time']}")
                    self.update_test_data({'downloads': downloads})

                elif x == 'fasta_stats':
                    with timer() as get_elapsed_time:
                        job_id, output_id = self.run_fasta_stats(
                            sth_id,
                            datasets[dataset_key],
                            output_name=f'{dataset_key}_output')
                        jobs[dataset_key] = {}
                        jobs[dataset_key]['job_id'] = job_id
                        pending_jobs = [job_id]
                        self.wait_for_jobs(
                            pending_jobs,
                            message=f"Running {x} for {y}G dataset",
                            check=False,
                        )
                    elapsed_time = get_elapsed_time()
                    jobs[dataset_key]["time"] = elapsed_time
                    jobs[dataset_key]["state"] = self.get_job_state(job_id)
                    self.update_test_data({"jobs": jobs})

    def get_job_state(self, job_id):
        job_state = self.galaxy_instance.jobs.show_job(job_id).get('state')
        return job_state

    def update_test_data(self, data):
        if os.path.exists(self.test_filename):
            with open(self.test_filename) as handle:
                test_data = yaml.safe_load(handle)['test_data']
        else:
            test_data = {}
        test_data = {
            **test_data,
            **data,
        }
        with open(self.test_filename, 'w') as handle:
            yaml.dump({'test_data': test_data}, handle)

    def download_dataset(self, dataset_id, dataset_key, use_default_filename=False):
        file_path = os.path.join(self.working_dir, dataset_key) if dataset_key else os.getcwd()
        error = None
        with timer() as get_elapsed_time:
            # Action to time
            try:
                self.galaxy_instance.datasets.download_dataset(
                    dataset_id, file_path=file_path, use_default_filename=use_default_filename
                )
            except Exception as e:
                self.log.info(repr(e))
                error = repr(e)
        elapsed_time = get_elapsed_time() if not error else None
        return {'time': elapsed_time, 'error': error}

    def make_building_block_history(self):
        # print(seed_user)
        # gi = GalaxyInstance("https://usegalaxy.org.au", seed_user['key'])
        # gi.datasets = DatasetClient(gi)
        # gi.histories = HistoryClient(gi)
        # # datetime_utc = datetime.now(timezone.utc).strftime("%Y-%m-%d_%H:%M:%S")
        building_block_history = self.galaxy_instance.histories.create_history(name=f'ST_building_block_history')
        bbh_id = building_block_history['id']

        block_datasets = {}
        jobs_pending = []

        for x in [1, 2, 4, 6, 8, 10]:
            dataset_name = f"block_{x}G"
            job_id, output_id  = self.run_seqtk_sample(bbh_id, fasta_dataset_id, dataset_name, subsample_size=x*NUM_READS_FOR_1G, seed=4)
            jobs_pending.append(job_id)
            block_datasets[dataset_name] = output_id

        self.wait_for_jobs(jobs_pending)

        with open(building_block_history_filename, 'w') as handle:
            yaml.dump({'id': bbh_id, 'datasets': block_datasets}, handle, sort_keys=False)

        self.share_with_nonseed_users(bbh_id)

    def create_junk_datasets(self, history_id, num=1, size=5):
        pending_jobs = []
        for x in range(num):
            job_id, dataset_id = self.run_seqtk_sample(
                history_id,
                fasta_dataset_id,
                subsample_size=size * NUM_READS_FOR_1G,
                output_name=f"throwaway_{size}G",
            )
            pending_jobs.append(job_id)
        self.wait_for_jobs(pending_jobs, message="Creating datasets to fill cache")

    def share_with_nonseed_users(self, history_id):
        other_user_ids = [
            user_info[u]["id"] for u in user_info if not user_info[u].get("seed")
        ]  # need to store user IDs in yaml file
        self.galaxy_instance.histories.share_with_users(history_id, other_user_ids) 

    def run_galaxy_job(self, history_id, tool_id, input_params, output_name, input_format="legacy"):
        job_dict = self.galaxy_instance.tools.run_tool(
            history_id,
            tool_id,
            input_params,
            input_format=input_format,
        )

        job_id = job_dict["jobs"][0]["id"]
        output_id = job_dict["outputs"][0]["id"]

        self.galaxy_instance.datasets.rename_dataset(output_id, output_name)

        return job_id, output_id

    def run_seqtk_sample(
        self,
        history_id,
        dataset_id,
        output_name="throwaway_2G",
        subsample_size=2 * NUM_READS_FOR_1G,
        seed=random.randint(1, 1000),
    ):

        seqtk_input_params = {
            "s": seed,
            "in_file": {"values": [{"src": "hda", "id": dataset_id}]},
            "subsample_size": subsample_size,
        }

        tool_id = "toolshed.g2.bx.psu.edu/repos/iuc/seqtk/seqtk_sample/1.4+galaxy0"

        return self.run_galaxy_job(history_id, tool_id, seqtk_input_params, output_name)

    def run_fasta_stats(
        self,
        history_id,
        dataset_id,
        output_name,
    ):

        input_params = {
            "fasta": {"values": [{"src": "hda", "id": dataset_id}]},
        }

        tool_id = "toolshed.g2.bx.psu.edu/repos/iuc/fasta_stats/fasta-stats/2.0"

        return self.run_galaxy_job(history_id, tool_id, input_params, output_name)

    def deep_copy_dataset_with_cat1(self, history_id, dataset_id, output_name): # Make a copy using cat1 so that dataset is created on storage backend
        input_params = {
            "input1": {"values": [{"src": "hda", "id": dataset_id}]},
        }

        tool_id = "cat1"
        return self.run_galaxy_job(history_id, tool_id, input_params, output_name)

    def run_mothur_merge(self, history_id, dataset_ids, output_name):
        input_params = {
            "merge|inputs": {"type": "fasta", "values": [{"src": "hda", "id": dataset_id} for dataset_id in dataset_ids]},
        }

        tool_id = "toolshed.g2.bx.psu.edu/repos/iuc/mothur_merge_files/mothur_merge_files/1.39.5.0"
        return self.run_galaxy_job(history_id, tool_id, input_params, output_name)

    def run_cutadapt(self, history_id, dataset_id, output_name):
        # input_params = {
        #     "library|input1": {
        #         "type": "single",
        #         "values": [{"src": "hda", "id": dataset_id}],
        #     },
        #     "other_trimming_options|shorten_options": {
        #         "--length": 20,
        #         "shorten_values": True,
        #     },
        # }

        # input_params = {
        #     "library": {
        #         "__current_case__": 0,
        #         "input_1": {"values": [{"id": dataset_id, "src": "hda"}]},
        #         "r1": {"adapters": [], "anywhere_adapters": [], "front_adapters": []},
        #         "type": "single",
        #     },
        #     # 'other_trimming_options': {
        #     #     'shorten_options': {
        #     #         '__current_case__': 0,
        #     #         'length': '20',
        #     #         'shorten_values': 'True'
        #     #     },
        #     # },

        # }

        input_params = {
            "adapter_options": {
                "action": "trim",
                "error_rate": "0.1",
                "match_read_wildcards": False,
                "no_indels": False,
                "no_match_adapter_wildcards": True,
                "overlap": "3",
                "revcomp": False,
                "times": "1",
            },
            "filter_options": {
                "discard_casava": False,
                "discard_trimmed": False,
                "discard_untrimmed": False,
                "max_average_error_rate": "",
                "max_expected_errors": "",
                "max_n": "",
                "maximum_length": "",
                "maximum_length2": "",
                "minimum_length": "1",
                "minimum_length2": "",
                "pair_filter": "any",
            },
            "library": {
                "__current_case__": 0,
                "input_1": {
                    "values": [{"id": dataset_id, "src": "hda"}]
                },
                "r1": {"adapters": [], "anywhere_adapters": [], "front_adapters": []},
                "type": "single",
            },
            "other_trimming_options": {
                "cut": "0",
                "cut2": "0",
                "nextseq_trim": "0",
                "poly_a": False,
                "quality_cutoff": "0",
                "quality_cutoff2": "",
                "shorten_options": {
                    "__current_case__": 0,
                    "length": "20",
                    "shorten_end": "3prime",
                    "shorten_values": "True",
                },
                "shorten_options_r2": {
                    "__current_case__": 1,
                    "shorten_values_r2": "False",
                },
                "trim_n": False,
            },
            "output_selector": None,
            "read_mod_options": {
                "length_tag": None,
                "rename": None,
                "strip_suffix": None,
                "zero_cap": False,
            },
        }
        tool_id = "toolshed.g2.bx.psu.edu/repos/lparsons/cutadapt/cutadapt/4.9+galaxy1"
        return self.run_galaxy_job(history_id, tool_id, input_params, output_name, input_format="21.01")

    def wait_for_jobs(
        self,
        job_ids,
        maxwait=12000,
        interval=30,
        check=True,
        message="Waiting for jobs"
    ):

        unfinished_job_ids = job_ids
        num_jobs = len(unfinished_job_ids)

        def check_and_get_jobs():
            job_terminal_states = []
            for job_id in unfinished_job_ids:
                try:
                    job = self.galaxy_instance.jobs.show_job(job_id)
                except ConnectionError as e:
                    self.log.info('Encountered bioblend connection error, waiting for next iteration.')
                    raise NotReady(f"Jobs are in non-terminal states")
                state = job["state"]
                if state in ["ok", "error"]:
                    if check and state != "ok":
                        raise Exception(f"Job {job_id} is in terminal state {state}")
                    unfinished_job_ids.remove(job_id)
                    job_terminal_states.append(state)
                # print(f'waiting for job {job_id}')
            if len(unfinished_job_ids) == 0:
                return job_terminal_states
            self.log.info(
                f"  {message}: ({num_jobs-len(unfinished_job_ids)}/{num_jobs} completed)"
            )
            raise NotReady(f"Jobs are in non-terminal states")

        return wait_on(check_and_get_jobs, maxwait=maxwait, interval=interval)

def get_cutadapt_input_params(dataset_id):
    # overkill, but I couldn't get it to work the normal way.
    # return params to run on a single dataset and shorted reads to 20bps.
    # this way we can ensure that input_size >> output_size and we are
    # measuring the right thing.
    return {
            "adapter_options": {
                "action": "trim",
                "error_rate": "0.1",
                "match_read_wildcards": False,
                "no_indels": False,
                "no_match_adapter_wildcards": True,
                "overlap": "3",
                "revcomp": False,
                "times": "1",
            },
            "filter_options": {
                "discard_casava": False,
                "discard_trimmed": False,
                "discard_untrimmed": False,
                "max_average_error_rate": "",
                "max_expected_errors": "",
                "max_n": "",
                "maximum_length": "",
                "maximum_length2": "",
                "minimum_length": "1",
                "minimum_length2": "",
                "pair_filter": "any",
            },
            "library": {
                "__current_case__": 0,
                "input_1": {
                    "values": [{"id": dataset_id, "src": "hda"}]
                },
                "r1": {"adapters": [], "anywhere_adapters": [], "front_adapters": []},
                "type": "single",
            },
            "other_trimming_options": {
                "cut": "0",
                "cut2": "0",
                "nextseq_trim": "0",
                "poly_a": False,
                "quality_cutoff": "0",
                "quality_cutoff2": "",
                "shorten_options": {
                    "__current_case__": 0,
                    "length": "20",
                    "shorten_end": "3prime",
                    "shorten_values": "True",
                },
                "shorten_options_r2": {
                    "__current_case__": 1,
                    "shorten_values_r2": "False",
                },
                "trim_n": False,
            },
            "output_selector": None,
            "read_mod_options": {
                "length_tag": None,
                "rename": None,
                "strip_suffix": None,
                "zero_cap": False,
            },
        }


def setup_global_logger(log_file=None): # adapted from ephemeris
    # Formatter for log messages
    formatter = logging.Formatter("%(asctime)s %(levelname)-5s - %(message)s")

    # Console handler with the formatter
    console = logging.StreamHandler()
    console.setFormatter(formatter)

    # Create logger and add both handlers
    logger = logging.getLogger("my_logger")
    logger.setLevel(logging.DEBUG)
    logger.addHandler(console)   # Adds the console handler

    file_handler = logging.FileHandler(log_file)
    logger.addHandler(file_handler)
    logger.info(f"Storing log file in: {log_file}")
    return logger


if __name__ == "__main__":
    main()
