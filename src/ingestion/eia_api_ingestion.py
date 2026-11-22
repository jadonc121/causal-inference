import pandas as pd
import numpy as np
import requests

from IPython.display import HTML
from typing import Optional, List, Tuple
from src.ingestion.common import write_dataframe_to_csv

## CONSTANTS

EIA_BASE_URL = "https://api.eia.gov/v2/"

N_MAX_ROWS_EIA_API = 5000

## FUNCTIONS
def _make_url_request(
    url: str,
    request_params: dict = None,
    headers: dict = None
):
    """
    Make a request to retrieve a URL response from the given url.

    Args:
        url: String of URL to make the request to.

    Returns:
        The raw response object, if the given URL returns a status code of 200.

    Raises:
        ValueError: If the given URL returns a status code other than 200 (invalid request).

    TODO: Update docstring
    """
    response = requests.get(url=url, params=request_params, headers=headers)
    status_code = response.status_code
    
    if status_code != 200:
        print(f"Failed request with status code {status_code} for given URL and params.\n")

    return response

def _check_response_error(raw_response: requests.Response) -> None:
    """
    TODO: Add docstring
    TODO: Determine if possible for multiple errors and how to generalize
    """
    response = raw_response.json()

    if "error" in response.keys():
        if isinstance(response["error"], dict):
            error_code = response["error"].get("code")
            error_msg = response["error"].get("message")
            failure_msg = f"Error Code: {error_code} | {error_msg}" 
        else: # Unknown error
            failure_msg = f"An unknown error occurred:\nError Code: {response["error"]}"

        raise ValueError(failure_msg)

def _check_valid_api_key(api_key: str):
    """
    Check if the given EIA API key is valid.

    Args:
        api_key: The user's EIA API key as a string.

    Returns:
        Boolean representing if the API key is valid or not.

    Raises:
        ValueError: If the response object's status code is not 200 (invalid request).

    TODO: Determine what to display for success/fail: prints, raise exception, return False, etc.
    TODO: Add specific exception handling
    TODO: Determine if a different request method is better instead of retrieving entire response, e.g., not requests.get
    """

    raw_response = _make_url_request(url=EIA_BASE_URL, request_params={"api_key": api_key})
    _check_response_error(raw_response=raw_response)

def _build_request_params(
    api_key: str, 
    query_params: dict
) -> dict:
    """
    Accepts params dicts from get_data func if validations pass
    Passes request params to make_request

    Datatypes from data_params:
    route_ids: List[str],
    data_columns: List[str],
    facets: dict[facet_id: List[facet_vals]]
    freq: str of freq format
    start_date: format str
    end_date: format str
    sort_by: dict: col_name: direction
    subset: int
    offset: int

    TODO: Add docstring
    """

    data_cols_params = {"data[]": query_params.get("data_columns")}

    facet_params = {}
    if query_params.get("facets"):
        for facet_id, facet_values in query_params["facets"].items():
            facet_params.update({f"facets[{facet_id}][]": facet_values})

    freq_params = {}
    if query_params.get("freq"):
        freq_params.update({"frequency": query_params["freq"]})
    
    date_range_params = {}
    if query_params.get("start_date"):
        date_range_params.update({"start": query_params["start_date"]})

    if query_params.get("end_date"):
        date_range_params.update({"end": query_params["end_date"]})

    sort_by_params = {}
    if query_params.get("sort_by"):
        for pref, (col_name, direction) in enumerate(query_params["sort_by"].items()):
            sort_by_params.update({f"sort[{pref}][column]": col_name})
            sort_by_params.update({f"sort[{pref}][direction]": direction})

    subset_params = {}
    if query_params.get("subset"):
        subset_params.update({"length": query_params["subset"]})

    offset_params = {}
    if query_params.get("offset"):
        offset_params.update({"offset": query_params["offset"]})

    request_params = {"api_key": api_key}
    request_params |= data_cols_params | facet_params | freq_params | date_range_params
    request_params |= sort_by_params | subset_params | offset_params

    return request_params

def _build_route_lineage(raw_route_ids: List[str]) -> str:
    """
    Create a string representation of the route IDs as a simple DAG.

    Args:
        raw_route_ids: List of strings of route IDs in order from highest to lowest in their lineage.

    Returns:
        The formatted DAG of the route ID lineage as a string.
    """
    cleaned_routes_ids = []
    for route in raw_route_ids:
        cap_route_list = [word.capitalize() for word in route.split("-")]
        cleaned_routes_ids.append(" ".join(cap_route_list))

    return " -> ".join(cleaned_routes_ids)

def _extract_metadata(
    response: dict,
    route_ids: List[str]
) -> dict:
    """
    Retrieve and format base metadata for a terminal route, optionally with subfacet metadata.
    TODO: Add docstring
    """

    route_desc = response.get("description").replace("\r\n", " ")
    route_desc = " ".join(route_desc.split())

    route_lineage = _build_route_lineage(raw_route_ids=route_ids)
    full_route_id = "/".join(route_ids)

    general_df = pd.DataFrame(
        [route_ids[-1], full_route_id, route_lineage, response.get("name", route_ids[-1]), route_desc],
        index=["Route ID", "Full Route ID", "Route Lineage", "Route Name", "Description"],
        columns=[""]
    )

    date_ranges_df = pd.DataFrame(
        [response.get("startPeriod"), response.get("endPeriod")],
        index=["Start Period", "End Period"],
        columns=["period"]
    ).reset_index(names=["date"])

    defaults_df = pd.DataFrame(
        [response.get("defaultDateFormat"), response.get("defaultFrequency")],
        index=["Default Date Format", "Default Frequency"],
        columns=["value"]
    ).reset_index(names=["setting"])

    freq_df = pd.DataFrame(response.get("frequency"))
    freq_df.columns = ["frequency_" + col for col in freq_df.columns]

    facets_df = pd.DataFrame(response.get("facets"))
    facets_df.columns = ["facet_" + col for col in facets_df.columns]

    data_df = pd.DataFrame(response.get("data")).transpose().reset_index(names=["id"])
    data_df.columns = ["data_" + col for col in data_df.columns]

    metadata_dfs = {
        "general": general_df,
        "date_ranges": date_ranges_df,
        "defaults": defaults_df,
        "frequency": freq_df,
        "facets": facets_df,
        "data": data_df
    }

    return metadata_dfs

def _side_by_side(*dfs, titles: List[str], align: str = "right"):
    """
    Format and display a given list of dataframes to be side by side using HTML with title headers.

    Args:
        *dfs: List of pandas dataframes
        titles: List of strings for the given dataframes.

    Raises:
        ValueError: If the length of dfs and titles mismatch.
    """
    length_mismatch_assert_msg = (
        f"dfs and titles must be of the same length. "
        f"Received lengths of {len(dfs)} and {len(titles)}."
    )
    assert len(dfs) == len(titles), length_mismatch_assert_msg

    align_values = ["left", "right", "center", "justify"]
    assert align in align_values, f"align must be one of {align_values}, received: {align}"

    html = '<div style="display:flex">'

    for df, title in zip(dfs, titles):
        html += '<div style="margin-right: 2em; text-align:center">'
        html += f'<h4>{title}</h4>'
        df_html = df.to_html()

        if align != "right":
            df_html = df_html.replace("<td>", f'<td style="text-align:{align};">')

        html += df_html
        html += '</div>'

    html += '</div>'

    display(HTML(html))

def _display_metadata(metadata: dict) -> None:
    """
    Display formatted base and facet metadata for a route, side by side, in sections.

    TODO: Add docstring
    """

    spacer = "-"*25
    print(f"{spacer} Route Metadata Info {spacer}")

    _side_by_side(metadata["general"], titles=["General Info"], align="justify")
    _side_by_side(metadata["date_ranges"], metadata["defaults"], titles=["Date Ranges", "Defaults"])
    _side_by_side(metadata["frequency"], titles=["Frequencies"])
    _side_by_side(metadata["data"], metadata["facets"], titles=["Data", "Facets"])

def _build_base_url(route_ids: Optional[List[str]] = None, get_data: bool = False):
    """
    TODO: Add docstring
    """
    base_url = EIA_BASE_URL
    full_route_id = "/".join(route_ids) if route_ids else ""
    data_substr = "/data" if get_data and route_ids else ""

    return f"{base_url}{full_route_id}{data_substr}"

def _retrieve_response(
    api_key: str,
    query_params: dict,
    get_data: bool = True
) -> dict:
    """
    TODO: Add docstring
    """

    base_url = _build_base_url(route_ids=query_params["route_ids"], get_data=get_data) # replace with dict.get()?
    request_params = _build_request_params(api_key=api_key, query_params=query_params)
    
    raw_response = _make_url_request(url=base_url, request_params=request_params)
    _check_response_error(raw_response=raw_response)

    return raw_response.json()["response"]

def _batch_data_request(
    api_key: str,
    data_params: dict,
    n_rows: int,
    verbose: bool = False
) -> pd.DataFrame:
    """
    TODO: Add docstring
    """
    if verbose: print(f"Batching data request for {n_rows} total rows...\n")

    batched_data_dfs = []

    n_max_rows = N_MAX_ROWS_EIA_API
    n_batches = int(np.ceil(n_rows/n_max_rows))

    n_rows_remaining = n_rows
    for batch_num in range(n_batches):
        if verbose: print(f"Batch {batch_num + 1} of {n_batches}")

        n_subset_rows = min(n_rows_remaining, n_max_rows)
        batch_params = {
            "subset": n_subset_rows, # at most this
            "offset": n_max_rows * batch_num
        }

        all_params = data_params | batch_params
        batch_response = _retrieve_response(api_key=api_key, query_params=all_params)
        batch_data_df = pd.DataFrame(batch_response["data"])
        batched_data_dfs.append(batch_data_df)

        n_rows_remaining -= n_subset_rows

    return pd.concat(batched_data_dfs, ignore_index=True) 

def _fetch_data(
    api_key: str,
    data_params: dict,
    batch_params: dict,
    verbose: bool = False
) -> pd.DataFrame:
    """
    TODO: Add docstring

    """
    if verbose: print("Data extraction started.")

    all_params = data_params | batch_params
    data_response = _retrieve_response(api_key=api_key, query_params=all_params, get_data=True)

    n_rows = int(data_response["total"])
    if n_rows == 0:
        print("\nWARNING: The number of rows returned was 0 for the given data params.")

    small_subset = False 
    subset_n_rows = batch_params.get("subset")
    if subset_n_rows and subset_n_rows <= N_MAX_ROWS_EIA_API:
        small_subset = True

    # Make batch decision
    if n_rows <= N_MAX_ROWS_EIA_API or small_subset:
        if verbose: print("No batching needed.")
        return pd.DataFrame(data_response["data"])

    n_rows_to_batch = subset_n_rows if subset_n_rows else n_rows
    return _batch_data_request(
        api_key=api_key,
        data_params=data_params,
        n_rows=n_rows_to_batch,
        verbose=verbose
    )

def run_eia_pipeline(
    get_data: bool, # True attempts to retireve, False implies view only
    api_key: str,
    route_ids: List[str],
    data_columns: Optional[List[str]] = None,
    facet_ids_to_filter: Optional[dict] = None, # id-value pairs
    freq_filter: Optional[str] = None, # str of freq type
    start_date_filter: Optional[str] = None,
    end_date_filter: Optional[str] = None,
    sort_by: Optional[dict] = None, # facet_id : facet value
    subset_n_rows: Optional[int] = None,
    offset_n_rows: Optional[int] = None,
    write_to_filepath: str = None,
    file_path: str = None,
    verbose: bool = False
) -> pd.DataFrame | None:
    """
    TODO: Add more basic checks at beginning?
    TODO: Add docstring
    """
    # Checks and validations
    assert isinstance(get_data, bool), f"get_data must be a bool, received {type(get_data)}"

    if subset_n_rows:
        assert isinstance(subset_n_rows, int), f"subset_n_rows must be an int, received {type(subset_n_rows)}"
    if offset_n_rows:
        assert isinstance(offset_n_rows, int), f"offset_n_rows must be an int, received {type(offset_n_rows)}"
    
    if write_to_filepath and not file_path:
        file_path_msg = f"You must set a file path to write to."
        raise ValueError(file_path_msg)
    
    if data_columns == [] or data_columns is None:
        print("WARNING: Empty data_columns results in a view-only result. get_data set to False.")
        get_data = False

    if verbose: print("Validating API key.")
    _check_valid_api_key(api_key=api_key)

    data_params = {
        "route_ids": route_ids,
        "data_columns": data_columns,
        "facets": facet_ids_to_filter,
        "freq": freq_filter,
        "start_date": start_date_filter,
        "end_date": end_date_filter,
        "sort_by": sort_by,
    }
    batch_params = {
        "subset": subset_n_rows,
        "offset": offset_n_rows
    }
    all_params = data_params | batch_params

    # Make initial request
    if verbose: print("Making initial data request now.")
    initial_response = _retrieve_response(api_key=api_key, query_params=all_params, get_data=False)

    # Check for terminal route IDs
    non_terminal = "routes" in initial_response.keys()
    if non_terminal:
        if verbose: print("Non-terminal route IDs received. Need terminal routes to receive data.")
        return pd.DataFrame(initial_response["routes"])
    if verbose: print("Terminal route IDs received.")

    if get_data:
        data_df = _fetch_data(
            api_key=api_key,
            data_params=data_params,
            batch_params=batch_params,
            verbose=verbose
        )

        # Write or return
        if verbose: print("Writing/Returning data.")
        if write_to_filepath:
            write_dataframe_to_csv(df=data_df, file_path=file_path)
        else:
            return data_df
        
    else: # View-only
        if verbose: print("Extracting and displaying metadata.")
        response_metadata = _extract_metadata(response=initial_response, route_ids=route_ids)
        _display_metadata(metadata=response_metadata)