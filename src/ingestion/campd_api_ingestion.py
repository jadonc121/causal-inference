# Imports
import time
import numpy as np
import pandas as pd
import requests
import threading
import concurrent.futures

from typing import Optional, List, Any
from IPython.display import display
from functools import partial
from tqdm.auto import tqdm
from src.config.constants import US_STATE_ABBREVS, US_STATE_NAMES
from src.ingestion.common import write_dataframe_to_csv


## CONSTANTS
CAM_BASE_URL = "https://api.epa.gov/easey/streaming-services/"
RATE_LIMIT_PAUSE_AMOUNT = 10 # seconds

## HELPER CLASSES
class RateLimitError(Exception):
    pass

# REQUEST HANDLERS

def _make_url_request(
    url: str,
    request_params: Optional[dict] = None,
    headers: Optional[dict] = None
) -> requests.Response:
    """
    Make a request to retrieve a URL response from the given url.

    Prints a message if the status code is not 200, but does not raise. Callers are expected to
    check the response body for errors, e.g., with _check_response_error.

    Args:
        url: String of URL to make the request to.
        request_params: Dict of query-string params to send with the request. Defaults to None.
        headers: Dict of HTTP headers to send with the request. Defaults to None.

    Returns:
        The raw response object, regardless of status code.
    """
    response = requests.get(url=url, params=request_params, headers=headers)
    status_code = response.status_code
    
    if status_code != 200:
        print(f"Failed request with status code {status_code} for given URL and params.\n")

    return response

def _check_response_error(raw_response: requests.Response) -> None:
    """
    TODO: Add docstring
    """

    status_code = raw_response.status_code
    response = raw_response.json()

    if status_code != 200:
        if status_code == 429:
            raise RateLimitError("Rate limit exceeded.")
        
        failure_msg = "Failures found:\n"
        if "error" in response.keys():
            error_code = response["error"]["code"]
            error_msg = response["error"]["message"]
            failure_msg += f"Error Code: {error_code} | {error_msg}"
        else:
            if isinstance(response["message"], list):
                for msg in response["message"]:
                    failure_msg += f"Failure message: {msg}\n"
            else: # str instance
                failure_msg += f"Failure message: {response["message"]}"

        raise ValueError(failure_msg)
    
def _retrieve_response(request_params: dict[str, Any]) -> List[dict[str, Any]]:
    """
    TODO: Add docstring
    """
    if not request_params.get("api_key"):
        raise ValueError("No API key was found in the request params.")
    
    if not request_params.get("route_path"):
        raise ValueError("No route path was provided.")
    
    route_path = request_params.get("route_path")

    cam_base_url = CAM_BASE_URL
    cam_route_url = cam_base_url + route_path

    # Make request
    raw_response = _make_url_request(url=cam_route_url, request_params=request_params)
    _check_response_error(raw_response=raw_response)

    return raw_response.json()

## DATA RETRIEVAL

def _get_rowwise_response(
    row: pd.Series,
    request_params: dict[str, Any],
    rate_limit: float,
    stop_event: threading.Event
) -> List[dict[str, Any]]:
    """
    TODO: Add docstring
    """

    if stop_event.is_set():
        return None # Skip request

    try:
        row_request_params = request_params | {"year": row["year"], "month": row["month"]}
        row_response = _retrieve_response(request_params=row_request_params)
    except RateLimitError:
        stop_event.set() # Halt future requests
        return None 
    except (ValueError, requests.RequestException):
        return None

    time.sleep(rate_limit)
    return row_response

def _run_parallel_requests(
    response_df: pd.DataFrame,
    request_params: dict,
    rate_limit: float,
    n_max_workers: int,
    stop_event: threading.Event,
    progress_bar: bool = False
) -> pd.DataFrame:
    """
    TODO: Add docstring
    """

    response_rows = [row for _, row in response_df.iterrows()]
    if progress_bar: 
        print(f"Fetching data over {len(response_rows)} requests in parallel: {n_max_workers} workers, {rate_limit}s rate limit")

    worker = partial(_get_rowwise_response, request_params=request_params, rate_limit=rate_limit, stop_event=stop_event)
    with concurrent.futures.ThreadPoolExecutor(max_workers=n_max_workers) as executor:
        executor_mapping = executor.map(worker, response_rows)

        if progress_bar:
            results = list(tqdm(executor_mapping, total=len(response_rows), desc="Fetching responses"))
        else:
            results = list(executor_mapping)

    response_df["response"] = results
    if progress_bar: print("Parallel fetch complete.")

    return response_df

def _run_sequential_request(
    response_df: pd.DataFrame,
    request_params: dict,
    rate_limit: float,
    stop_event: threading.Event,
    progress_bar: bool = False
) -> pd.DataFrame:
    """
    TODO: Add docstring
    """

    if progress_bar: 
        print(f"Fetching data over {len(response_df)} requests sequentially: {rate_limit}s rate limit")

    results = []
    response_rows = tqdm(
        response_df.iterrows(),
        total=len(response_df),
        desc="Fetching responses"
    )
    for _, row in response_rows:
        if stop_event.is_set():
            break
        results.append(_get_rowwise_response(
            row=row, 
            request_params=request_params, 
            rate_limit=rate_limit, 
            stop_event=stop_event
        ))

    n_unattemped_rows = len(response_df) - len(results)
    results += [None] * n_unattemped_rows
    response_df["response"] = results

    return response_df

def _fetch_data(
    request_params: dict[str, Any],
    years: List[int], 
    months: Optional[List[int]] = None,
    in_parallel: bool = False, # remove if faster
    rate_limit: float = None,
    n_max_workers: int = None, 
    verbose: bool = False
) -> pd.DataFrame: 
    """
    TODO: Add docstring
    TODO: Update to parallelized logic
    """

    if not rate_limit:
        rate_limit = RATE_LIMIT_PAUSE_AMOUNT

    if not n_max_workers:
        n_max_workers = 2 # make a default

    # Create grid of years x months
    response_grid = pd.DataFrame([
        [year, month, None] for year in years for month in months],
        columns = ["year", "month", "response"]
    )

    stop_event = threading.Event() # tracks rate limiting

    # Fill grid with responses
    if in_parallel:
        response_grid = _run_parallel_requests(
            response_df=response_grid,
            request_params=request_params,
            rate_limit=rate_limit,
            n_max_workers=n_max_workers,
            stop_event=stop_event,
            progress_bar=verbose
        )
    else:
        response_grid = _run_sequential_request(
            response_df=response_grid,
            request_params=request_params,
            rate_limit=rate_limit,
            stop_event=stop_event,
            progress_bar=verbose
        )

    if stop_event.is_set():
        print(f"Halted early because rate limiting was exceeded. Remaining requests were not attempted.")

    # Extract raw responses
    all_responses = []
    for response in response_grid["response"]:
        if isinstance(response, list):
            all_responses += response

    # Count failures
    failed = response_grid["response"].isna()
    n_failed = failed.sum()
    if n_failed:
        print(f"{n_failed} of {len(response_grid)} requests failed or were skipped.")
        if verbose:
            print("Failed requests:")
            display(response_grid.loc[failed, ["year", "month"]])

    if n_failed == len(response_grid):
        raise RuntimeError("No data was retrieved: all requests failed or were skipped.")
    
    return pd.DataFrame(all_responses).rename(columns={"stateCode": "state"})

## MAIN

def run_campd_pipeline(
    api_key: str,
    route_path: str,
    years: List[int], # 1995+
    months: Optional[List[int]] = None, # if empty, get all for given years
    states: Optional[List[str]] = None, # if empty, get for all states available
    write_to_file_path: bool = False,
    file_path: str = None,
    rate_limit: float = RATE_LIMIT_PAUSE_AMOUNT,
    in_parallel: bool = False, # switch to True by defualt if works
    n_max_workers: Optional[int] = None,
    verbose: bool = False
) -> pd.DataFrame | None:
    """
    TODO: Add docstring
    TODO: Decide of adding more checks for months and years in necessary, e.g., type and range checks
    """
    # Checks
    if verbose: print("Beginning pipeline. Running checks...")
    if states:
        states_set = set(np.char.upper(states))
        states_assert_msg = "states must contain only US states abbreviations."
        assert states_set.issubset(set(US_STATE_ABBREVS)), states_assert_msg
        states = list(states_set)

    if not isinstance(api_key, str):
        raise TypeError(f"api_key must be of type str, received type: {type(api_key)}")

    if not isinstance(route_path, str):
        raise TypeError(f"routes_path must be of type str, received type: {type(route_path)}")
    
    # lowest year in 1995, all ints
    # months must be ints in range

    if write_to_file_path and not file_path:
        file_path_msg = f"You must set a file path to write to."
        raise ValueError(file_path_msg)

    if not months or months == []:
        months = range(1, 13)

    # Check for single state
    single_state = None
    if states and len(states) == 1:
        single_state = states[0]
        if verbose: print(f"Single state condition applied: {single_state}")

    # Build params
    request_params = {
        "api_key": api_key, 
        "route_path": route_path, 
        "stateCode": single_state
    }

    # Make requests
    data_df = _fetch_data(
        request_params=request_params,
        years=years,
        months=months,
        in_parallel=in_parallel,
        rate_limit=rate_limit,
        n_max_workers=n_max_workers,
        verbose=verbose
    )

    # Filter out states, if applicable
    if states and len(states) > 1:
        if verbose: print("Filtering data to given states.")
        data_df = data_df[data_df["state"].isin(states)].reset_index(drop=True)

    # Write or return
    if verbose: print("Writing/Returning data.")
    if write_to_file_path:
        write_dataframe_to_csv(df=data_df, file_path=file_path)
    else:
        return data_df