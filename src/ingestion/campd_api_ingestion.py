# Imports
import numpy as np
import pandas as pd
import requests

from typing import Optional, List, Any
from src.config.constants import US_STATE_ABBREVS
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
    Validate a CAMPD API response and raise if the request failed.

    Does nothing on a 200 status code. Otherwise, builds a failure message from the error code
    or message(s) found in the JSON body from the CAMPD API.

    Args:
        raw_response: Response object returned by the request to check.

    Raises:
        RateLimitError: If the status code is 429.
        ValueError: If the status code is anything other than 200 or 429, with the API's error
            code/message(s) included in the exception text.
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
    Retrieve the JSON records from a CAMPD streaming-services route.

    Args:
        request_params: Dict of query-string params for the request. Must include "api_key" and
            "route_path", the latter being appended to the CAMPD base URL.

    Returns:
        The list of records, each a dict of field names to values, parsed from the response body.

    Raises:
        ValueError: If "api_key" or "route_path" is missing from request_params, or if the API
            responds with a non-200 status code.
        RateLimitError: If the API responds with a 429 status code.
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

## MAIN

def run_campd_pipeline(
    api_key: str,
    route_path: str,
    years: List[int], # 1995+
    months: Optional[List[int]] = None, # if empty, get all for given years
    states: Optional[List[str]] = None, # if empty, get for all states available
    write_to_file_path: bool = False,
    file_path: Optional[str] = None,
    verbose: bool = False
) -> pd.DataFrame | None:
    """
    Run the CAMPD ingestion pipeline to fetch a state-by-month panel and write or return it.

    Validates inputs, builds the pipe-delimited query params, requests the route, and 
    either returns or writes the dataframe.

    Args:
        api_key: EPA CAMPD API key.
        route_path: Route path appended to the CAMPD base URL to request data from.
        years: Years to retrieve data for. Data is only available from 1995 onward.
        months: Months to retrieve data for, each in [1, 12]. If empty, all months of the given
            years are retrieved. Defaults to None.
        states: US state abbreviations to retrieve data for (case-insensitive). If empty, all
            available states are retrieved. Defaults to None.
        write_to_file_path: Whether to write the data to a CSV instead of returning it.
            Defaults to False.
        file_path: Path of the CSV to write to. Required if write_to_file_path is True.
            Defaults to None.
        verbose: Whether to print progress messages. Defaults to False.

    Returns:
        The retrieved data with a "state" column, or None if the data was written to file_path.

    Raises:
        TypeError: If api_key or route_path is not a string.
        AssertionError: If the minimum year is before 1995, any month is outside [1, 12], or
            states contains values that are not US state abbreviations.
        ValueError: If write_to_file_path is True and no file_path is given, or if the API
            request fails.
        RateLimitError: If the API responds with a 429 status code.
    """
    # Checks
    if verbose: print("Beginning pipeline. Running checks...")

    if not isinstance(api_key, str):
        raise TypeError(f"api_key must be of type str, received type: {type(api_key)}")

    if not isinstance(route_path, str):
        raise TypeError(f"routes_path must be of type str, received type: {type(route_path)}")
    
    assert min(years) >= 1995, f"Data is only available starting from 1995. Received a min year of {min(years)}."

    if months:
        for m in months:
            month_assert_msg = f"Months must be ints and take values in [1,12], received a value of {m} of type {type(m)}"
            assert m in range(1, 13), month_assert_msg
    
    if states:
        states_set = set(np.char.upper(states))
        states_assert_msg = "states must contain only US states abbreviations."
        assert states_set.issubset(set(US_STATE_ABBREVS)), states_assert_msg
        states = list(states_set)

    if write_to_file_path and not file_path:
        file_path_msg = f"You must set a file path to write to."
        raise ValueError(file_path_msg)

    # Build params
    if not months or months == []:
        months = range(1, 13)

    years_param = "|".join([str(year) for year in years])
    months_param = "|".join([str(month) for month in months])
    request_params = {
        "api_key": api_key, 
        "route_path": route_path, 
        "year": years_param,
        "month": months_param,
    }
    if states:
        states_param = "|".join(states)
        request_params.update({"stateCode": states_param})

    # Make request and convert to df
    if verbose: print(f"Retrieving data.")
    data_response = _retrieve_response(request_params=request_params)
    data_df = pd.DataFrame(data_response).rename(columns={"stateCode": "state"})

    # Write or return
    if verbose: print("Writing/Returning data.")
    if write_to_file_path:
        write_dataframe_to_csv(df=data_df, file_path=file_path)
    else:
        return data_df