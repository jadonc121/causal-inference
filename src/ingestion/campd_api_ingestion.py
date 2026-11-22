# Imports
import pandas as pd
import requests

from typing import Optional, List, Any

from src.ingestion.common import write_dataframe_to_csv


## CONSTANTS
CAM_BASE_URL = "https://api.epa.gov/easey/streaming-services/"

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

        # print(response) # testing only
        raise ValueError(failure_msg)
    
def _retrieve_response(
    route_path: str,
    request_params: dict[str, Any]
) -> dict:
    """
    TODO: Add docstring
    """
    if not request_params.get("api_key"):
        raise ValueError("No API key was found in the request params.")

    cam_base_url = CAM_BASE_URL
    cam_route_url = cam_base_url + route_path

    # Make request
    raw_response = _make_url_request(url=cam_route_url, request_params=request_params)
    _check_response_error(raw_response=raw_response)

    return raw_response.json()

## 


## MAIN

def run_campd_pipeline(
    api_key: str,
    route_path: str,
    years: List[int], # 1995+
    months: Optional[List[int]] = None, # if empty, get all for given years
    states: Optional[List[str]] = None, # if empty, get for all states available
    write_to_file_path: bool = False,
    file_path: str = None,
    verbose: bool = False
) -> pd.DataFrame | None:
    """
    TODO: Add docstring

    """

    pass