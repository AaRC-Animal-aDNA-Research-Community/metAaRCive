import sys
import pandas as pd
import warnings 
import argparse
import http.client
import urllib.parse
from urllib.parse import urlparse
import urllib.request
import io
import json
import re
import os
import time
import requests
import geopandas as gpd
from shapely.geometry import Point

# Dictionary to store tested URLs and outcomes (retained for caching functionality)
tested_urls = {}

# Cache of HTTP status codes from url_status() (0 = server could not be reached)
url_status_cache = {}

# Cache for UBERON term validation results
uberon_cache = {}

# Optional NCBI API key (raises the E-utilities rate limit from 3 to 10 requests/sec)
NCBI_API_KEY = os.environ.get("NCBI_API_KEY", "").strip()

# Hard-coded lists for ENA and country validations
ENA_TECH_ALLOWED = [
    "BGISEQ", "CAPILLARY", "DNBSEQ", "ELEMENT", "GENAPSYS", "GENEMIND",
    "HELICOS", "ILLUMINA", "ION_TORRENT", "LS454", "OXFORD_NANOPORE",
    "PACBIO_SMRT", "TAPESTRI", "VELA_DIAGNOSTICS", "ULTIMA"
]

ENA_LIB_ALLOWED = [
    "WGS", "WGA", "Targeted-Capture", "AMPLICON", "Hi-C", "RAD-Seq", "GBS", 
    "Synthetic-Long-Read", "RNA-Seq", "OTHER"
]

COUNTRY_ALLOWED = [
    "Afghanistan", "Albania", "Algeria", "American Samoa", "Andorra", "Angola", "Anguilla",
    "Antarctica", "Antigua and Barbuda", "Arctic Ocean", "Argentina", "Armenia", "Aruba",
    "Ashmore and Cartier Islands", "Atlantic Ocean", "Australia", "Austria", "Azerbaijan",
    "Bahamas", "Bahrain", "Baltic Sea", "Baker Island", "Bangladesh", "Barbados",
    "Bassas da India", "Belarus", "Belgium", "Benin", "Bermuda", "Bhutan",
    "Bolivia", "Borneo", "Bosnia and Herzegovina", "Botswana", "Bouvet Island", "Brazil",
    "British Virgin Islands", "Brunei", "Bulgaria", "Burkina Faso", "Burundi", "Cambodia",
    "Cameroon", "Canada", "Cape Verde", "Cayman Islands", "Central African Republic", "Chad",
    "Chile", "China", "Christmas Island", "Clipperton Island", "Cocos Islands", "Colombia",
    "Comoros", "Cook Islands", "Coral Sea Islands", "Costa Rica", "Cote d'Ivoire", "Croatia",
    "Cuba", "Curacao", "Cyprus", "Czechia", "Democratic Republic of the Congo", "Denmark",
    "Djibouti", "Dominica", "Dominican Republic", "Ecuador", "Egypt", "El Salvador",
    "Equatorial Guinea", "Eritrea", "Estonia", "Eswatini", "Ethiopia", "Europa Island",
    "Falkland Islands (Islas Malvinas)", "Faroe Islands", "Fiji", "Finland", "France",
    "French Guiana", "French Polynesia", "French Southern and Antarctic Lands", "Gabon",
    "Gambia", "Gaza Strip", "Georgia", "Germany", "Ghana", "Gibraltar", "Glorioso Islands",
    "Greece", "Greenland", "Grenada", "Guadeloupe", "Guam", "Guatemala", "Guernsey", "Guinea",
    "Guinea-Bissau", "Guyana", "Haiti", "Heard Island and McDonald Islands", "Honduras",
    "Hong Kong", "Howland Island", "Hungary", "Iceland", "India", "Indian Ocean", "Indonesia",
    "Iran", "Iraq", "Ireland", "Isle of Man", "Israel", "Italy", "Jamaica", "Jan Mayen",
    "Japan", "Jarvis Island", "Jersey", "Johnston Atoll", "Jordan", "Juan de Nova Island",
    "Kazakhstan", "Kenya", "Kerguelen Archipelago", "Kingman Reef", "Kiribati", "Kosovo",
    "Kuwait", "Kyrgyzstan", "Laos", "Latvia", "Lebanon", "Lesotho", "Liberia", "Libya",
    "Liechtenstein", "Line Islands", "Lithuania", "Luxembourg", "Macau", "Madagascar",
    "Malawi", "Malaysia", "Maldives", "Mali", "Malta", "Marshall Islands", "Martinique",
    "Mauritania", "Mauritius", "Mayotte", "Mediterranean Sea", "Mexico",
    "Micronesia, Federated States of", "Midway Islands", "Moldova", "Monaco", "Mongolia",
    "Montenegro", "Montserrat", "Morocco", "Mozambique", "Myanmar", "Namibia", "Nauru",
    "Navassa Island", "Nepal", "Netherlands", "New Caledonia", "New Zealand", "Nicaragua",
    "Niger", "Nigeria", "Niue", "Norfolk Island", "North Korea", "North Macedonia",
    "North Sea", "Northern Mariana Islands", "Norway", "Oman", "Pacific Ocean", "Pakistan",
    "Palau", "Palmyra Atoll", "Panama", "Papua New Guinea", "Paracel Islands", "Paraguay",
    "Peru", "Philippines", "Pitcairn Islands", "Poland", "Portugal", "Puerto Rico", "Qatar",
    "Republic of the Congo", "Reunion", "Romania", "Ross Sea", "Russia", "Rwanda",
    "Saint Barthelemy", "Saint Helena", "Saint Kitts and Nevis", "Saint Lucia",
    "Saint Martin", "Saint Pierre and Miquelon", "Saint Vincent and the Grenadines", "Samoa",
    "San Marino", "Sao Tome and Principe", "Saudi Arabia", "Senegal", "Serbia", "Seychelles",
    "Sierra Leone", "Singapore", "Sint Maarten", "Slovakia", "Slovenia", "Solomon Islands",
    "Somalia", "South Africa", "South Georgia and the South Sandwich Islands", "South Korea",
    "South Sudan", "Southern Ocean", "Spain", "Spratly Islands", "Sri Lanka",
    "State of Palestine", "Sudan", "Suriname", "Svalbard", "Sweden", "Switzerland", "Syria",
    "Taiwan", "Tajikistan", "Tanzania", "Tasman Sea", "Thailand", "Timor-Leste", "Togo",
    "Tokelau", "Tonga", "Trinidad and Tobago", "Tromelin Island", "Tunisia", "Turkey",
    "Turkmenistan", "Turks and Caicos Islands", "Tuvalu", "Uganda", "Ukraine",
    "United Arab Emirates", "United Kingdom", "Uruguay", "USA", "Uzbekistan", "Vanuatu",
    "Venezuela", "Viet Nam", "Virgin Islands", "Wake Island", "Wallis and Futuna",
    "West Bank", "Western Sahara", "Yemen", "Zambia", "Zimbabwe"
]

# Dictionary to map Natural Earth dataset country names to COUNTRY_ALLOWED names
NATURALEARTH_TO_COUNTRY = {
    "United States of America": "USA",
    "Dem. Rep. Congo": "Democratic Republic of the Congo",
    "Central African Rep.": "Central African Republic",
    "Eq. Guinea": "Equatorial Guinea",
    "S. Sudan": "South Sudan",
    "Bosnia and Herz.": "Bosnia and Herzegovina",
    "Dominican Rep.": "Dominican Republic",
    "Falkland Is.": "Falkland Islands (Islas Malvinas)",
    "Solomon Is.": "Solomon Islands",
    "W. Sahara": "Western Sahara",
    "Vietnam": "Viet Nam",
    "Brunei Darussalam": "Brunei",
    "Lao PDR": "Laos",
    "Dem. Rep. Korea": "North Korea",
    "Korea": "South Korea",
    "Côte d'Ivoire": "Cote d'Ivoire",
    "eSwatini": "Eswatini",
    "Palestine": "State of Palestine",
    "West Bank": "State of Palestine",
    "Gaza Strip": "State of Palestine",
    "Russian Federation": "Russia",
    "Macedonia": "North Macedonia",
    "Republic of Congo": "Republic of the Congo",
    "The Bahamas": "Bahamas",
    "Faeroe Is.": "Faroe Islands",
    "Cabo Verde": "Cape Verde",
    "Åland": "Finland",
    "Akrotiri": "Cyprus"

}

# Hard-coded lists for ACCESSION validation
EBI_ARCHIVES = ["INSDC", "ENA", "SRA", "DDBJ"] # Retained, though unused in new ACCESSION logic
NGDC_ARCHIVES = ["GSA"]

# List of special strings to ignore
SPECIAL_STRINGS = ["missing", "not applicable", "AaRC curator"]

def url_status(url):
    """
    Performs a GET request using http.client and returns the final HTTP status code.
    Returns 0 if the server could not be reached (network error, timeout, unsupported
    scheme). Retries on 429/5xx responses and network failures. Caches the result.
    """
    url = str(url).strip()
    if url in url_status_cache:
        return url_status_cache[url]

    parsed_url = urlparse(url)
    scheme = parsed_url.scheme.lower()
    netloc = parsed_url.netloc
    path = parsed_url.path if parsed_url.path else '/'

    if parsed_url.query:
        path += '?' + parsed_url.query

    status_code = 0
    retries = 3

    for attempt in range(retries):
        conn = None
        try:
            if scheme == 'https':
                conn = http.client.HTTPSConnection(netloc, timeout=10)
            elif scheme == 'http':
                conn = http.client.HTTPConnection(netloc, timeout=10)
            else:
                url_status_cache[url] = 0
                return 0

            headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"}
            conn.request("GET", path, headers=headers)
            response = conn.getresponse()
            response.read()

            status_code = response.status

            # Retry on rate limiting (429 Too Many Requests) or server errors (5xx)
            if status_code == 429 or status_code >= 500:
                print(f"WARNING: URL existence check for {url} returned status {status_code} on attempt {attempt + 1}/{retries}. Retrying...", file=sys.stderr)
            else:
                break

        except Exception as e:
            status_code = 0 # 0 signals that the server could not be reached
            print(f"WARNING: URL existence check for {url} failed on attempt {attempt + 1}/{retries}. Error: {e}", file=sys.stderr)
        finally:
            if conn:
                conn.close()

        if attempt < retries - 1:
            time.sleep(2) # Wait before retrying

    url_status_cache[url] = status_code
    return status_code

def url_exists(url):
    """
    Checks if a URL is accessible (status < 400). Thin wrapper around url_status().
    """
    status = url_status(url)
    return 0 < status < 400

def url_status_outcome(status):
    """
    Classifies an HTTP status code from url_status() as 'found', 'not_found'
    (the server answered that the record does not exist) or 'unreachable'
    (network failure, rate limiting, server error or other unexpected response).
    """
    if 0 < status < 400:
        return "found"
    if status in (404, 410):
        return "not_found"
    return "unreachable"

def ncbi_eutils_url(endpoint, params):
    """
    Builds an NCBI E-utilities URL, adding NCBI_API_KEY from the environment if set.
    """
    params = dict(params)
    if NCBI_API_KEY:
        params["api_key"] = NCBI_API_KEY
    return f"https://eutils.ncbi.nlm.nih.gov/entrez/eutils/{endpoint}?{urllib.parse.urlencode(params, safe='[]')}"

def ncbi_rate_limit_sleep():
    """
    Delay to respect NCBI E-utilities rate limits
    (3 req/sec without an API key, 10 req/sec with one).
    """
    time.sleep(0.11 if NCBI_API_KEY else 0.35)

def ncbi_biosample_outcome(accession):
    """
    Looks up a BioSample accession in NCBI BioSample via ESearch.
    Returns 'found', 'not_found' or 'unreachable'.
    """
    ncbi_rate_limit_sleep()
    url = ncbi_eutils_url("esearch.fcgi", {"db": "biosample", "term": f"{accession}[accn]", "retmode": "json"})
    status, content = get_url_content(url)
    if status != 200:
        return "unreachable"
    try:
        result = json.loads(content)["esearchresult"]
        if "ERROR" in result:
            return "unreachable"
        return "found" if int(result.get("count", 0)) > 0 else "not_found"
    except (ValueError, KeyError, TypeError):
        return "unreachable"

def biosample_exists(accession):
    """
    Resolves a BioSample accession. Caches the result.
    - SAMC (NGDC): checked against the NGDC BioSample browser.
    - SAME/SAMN/SAMD (INSDC): checked against EBI BioSamples first, then NCBI BioSample.
      INSDC mirroring is incomplete, so some NCBI records are never visible at EBI.
    Returns (outcome, archive_label), where outcome is 'found', 'not_found' or
    'unreachable', and archive_label names the archive(s) consulted.
    """
    accession = str(accession).strip().upper()
    cache_key = f"BIOSAMPLE:{accession}"
    if cache_key in tested_urls:
        return tested_urls[cache_key]

    if accession.startswith("SAMC"):
        outcome = url_status_outcome(url_status(f"https://ngdc.cncb.ac.cn/biosample/browse/{accession}"))
        result = (outcome, "NGDC BioSample")
    else:
        ebi_outcome = url_status_outcome(url_status(f"https://www.ebi.ac.uk/biosamples/samples/{accession}"))
        if ebi_outcome == "found":
            result = ("found", "EBI BioSamples")
        else:
            ncbi_outcome = ncbi_biosample_outcome(accession)
            if ncbi_outcome == "found":
                result = ("found", "NCBI BioSample")
            elif ebi_outcome == "not_found" and ncbi_outcome == "not_found":
                result = ("not_found", "EBI BioSamples or NCBI BioSample")
            else:
                result = ("unreachable", "EBI BioSamples or NCBI BioSample")

    tested_urls[cache_key] = result
    return result

def get_url_content(url):
    """
    Retrieves the HTTP status code and content of a URL, with retries on failure.
    Returns (status_code, content_string).
    """
    url = str(url).strip()
    parsed_url = urlparse(url)
    scheme = parsed_url.scheme.lower()
    netloc = parsed_url.netloc
    path = parsed_url.path if parsed_url.path else '/'

    if parsed_url.query:
        path += '?' + parsed_url.query

    status_code = 0
    content = ""
    retries = 3

    for attempt in range(retries):
        conn = None
        try:
            if scheme == 'https':
                conn = http.client.HTTPSConnection(netloc, timeout=10)
            elif scheme == 'http':
                conn = http.client.HTTPConnection(netloc, timeout=10)
            else:
                return (0, "")

            conn.request("GET", path)
            response = conn.getresponse()
            status_code = response.status

            content = response.read().decode('utf-8', errors='ignore')

            # Retry on rate limiting (429 Too Many Requests) or server errors (5xx)
            if status_code == 429 or status_code >= 500:
                #print(f"WARNING: URL content fetch for {url} returned status {status_code} on attempt {attempt + 1}/{retries}. Retrying...", file=sys.stderr)
                pass
            else:
                break

        except Exception as e:
            status_code = 0
            content = ""
            #print(f"WARNING: URL content fetch for {url} failed on attempt {attempt + 1}/{retries}. Error: {e}", file=sys.stderr)
            pass
        finally:
            if conn:
                conn.close()

        if attempt < retries - 1:
            time.sleep(2)

    return (status_code, content)

def accession_mt_exists(accession):
    """
    Validates an NCBI Nucleotide accession using EFetch API. Caches the result.
    """
    accession = str(accession).strip()
    # Use a unique prefix to prevent cache key conflicts
    cache_key = f"ACC_MT:{accession}" 
    
    if cache_key in tested_urls:
        return tested_urls[cache_key]

    # Use EFetch instead of ESummary to better handle records without GI numbers
    def check_accession(acc):
        ncbi_rate_limit_sleep()
        full_url = ncbi_eutils_url("efetch.fcgi", {"db": "nucleotide", "id": acc, "rettype": "acc", "retmode": "text"})
        status, content = get_url_content(full_url)
        return status < 400 and acc.upper() in content.upper()
    
    # First attempt with the provided accession
    is_valid = check_accession(accession)

    # If it fails and lacks a version suffix, try appending '.1'
    if not is_valid and '.' not in accession:
        is_valid = check_accession(f"{accession}.1")
    
    tested_urls[cache_key] = is_valid
    return is_valid

def taxid_exists(taxid):
    """
    Checks if an NCBI Taxonomy ID is valid by constructing the API URL and
    using the cached url_exists function to check for existence (status < 400).
    """
    # taxid should now be a clean integer string (e.g., "9823")
    taxid = str(taxid).strip()
    if taxid in tested_urls:
        return tested_urls[taxid]

    # Construct the NCBI API URL
    url = f"https://api.ncbi.nlm.nih.gov/datasets/v2alpha/taxonomy/taxon/{taxid}"
    
    # Use the refactored url_exists function to check for the URL existence
    result = url_exists(url)
    
    # Cache the result under the taxid
    tested_urls[taxid] = result
    return result

def check_uberon_term_ols(uberon_id, session):
    """
    Validates an UBERON term using the EBI OLS4 API.
    Returns a tuple: (is_valid, error_detail_message, ontology_label)
    """
    if uberon_id in uberon_cache:
        return uberon_cache[uberon_id]

    purl_suffix = uberon_id.replace(":", "_")
    iri = f"http://purl.obolibrary.org/obo/{purl_suffix}"
    
    # OLS requires double URL encoded IRI
    encoded_iri = urllib.parse.quote(urllib.parse.quote(iri, safe=''), safe='')
    url = f"https://www.ebi.ac.uk/ols4/api/ontologies/uberon/terms/{encoded_iri}"
    
    retries = 3
    result = (False, "Unknown error resolving UBERON term.", None)

    for attempt in range(retries):
        time.sleep(1 if attempt > 0 else 0.2)  # Be polite, backoff slightly on retries
        
        try:
            response = session.get(url, timeout=15) # Increased timeout from 5 to 15 seconds
            
            if response.status_code == 404:
                result = (False, "UBERON term not found in EBI OLS4 database.", None)
                break
            elif response.status_code == 200:
                try:
                    data = response.json()
                    label = data.get("label")
                    if data.get("is_obsolete", False):
                        result = (False, "UBERON term is marked as obsolete.", label)
                    else:
                        result = (True, "", label)
                except ValueError:
                    result = (False, "API returned a 200 OK but the JSON was malformed.", None)
                break
            elif response.status_code == 429 or response.status_code >= 500:
                result = (False, f"API returned HTTP status {response.status_code} during validation.", None)
                if attempt < retries - 1:
                    print(f"WARNING: API error {response.status_code} for UBERON {uberon_id}. Retrying...", file=sys.stderr)
                    continue
                break
            else:
                result = (False, f"API returned HTTP status {response.status_code} during validation.", None)
                break

        except requests.RequestException as e:
            result = (False, f"Network failure while resolving UBERON term: {e}", None)
            if attempt < retries - 1:
                print(f"WARNING: Network failure for UBERON {uberon_id} on attempt {attempt + 1}/{retries}. Retrying... Error: {e}", file=sys.stderr)
                continue
            break

    uberon_cache[uberon_id] = result
    return result

def is_valid_biosample_accession_format(accession):
    """
    Uses regex to validate the BioSample accession format based on ENA guidance:
    Starts with SAM, followed by one of [E, D, N, C] (case-insensitive), 
    then an optional single uppercase letter (A or G), and finally one or more digits.
    E.g., SAME12345678, SAMEA115399878, SAMC00000001.
    """
    # Pattern: ^SAM[EDNC][A-Z]?\d+$
    # SAM: Literal 'SAM'
    # [EDNC]: One of E, D, N (INSDC) or C (NGDC)
    # [A-Z]?: Optional single uppercase letter (e.g., A for Assay, G for Group)
    # \d+: One or more digits
    pattern = re.compile(r"^SAM[EDNC][A-Z]?\d+$", re.IGNORECASE)
    return bool(pattern.match(accession.strip()))

def is_valid_age_value(value):
    """
    Validates a single clean string value against the rules for age values:
    - A number (float or integer)
    - A number preceded by ">"
    - Exactly "Inf"
    - Exactly "failed"
    """
    v = str(value).strip()
    
    # Case 1 & 2: Check for special strings (case-sensitive as requested)
    if v in ("Inf", "failed"):
        return True
    
    # Prepare for numeric check
    numeric_part = v
    if v.startswith(">"):
        numeric_part = v[1:].strip() # Remove '>' and strip whitespace
    
    # Check if the remaining part is numeric
    if not numeric_part: # If it was just ">"
        return False

    try:
        float(numeric_part)
        return True
    except (ValueError, TypeError):
        return False


def is_valid_ena_tech(value):
    return str(value).strip() in ENA_TECH_ALLOWED

def is_valid_ena_lib(value):
    return str(value).strip() in ENA_LIB_ALLOWED

def is_valid_country(value):
    """
    Checks if the country part (before the first ':') is in COUNTRY_ALLOWED.
    """
    s_value = str(value).strip()
    
    # Split by ':' and take the first part, then strip whitespace again.
    country_part = s_value.split(":", 1)[0].strip()
    
    return country_part in COUNTRY_ALLOWED

def is_special_string(value):
    """
    Checks if a value is one of the special ignored strings using a case-sensitive match.
    """
    # Compare the stripped input value directly against the list of SPECIAL_STRINGS
    return str(value).strip() in SPECIAL_STRINGS

def get_clean_values(cell_value):
    """
    Splits the cell value by semicolon, strips whitespace, and filters out 
    empty strings and special ignored strings (case-sensitive).
    
    Args:
        cell_value: The raw value from the pandas cell.
        
    Returns:
        A list of cleaned, non-special, non-empty string values.
    """
    # Convert to string, strip, split by semicolon, and strip individual values
    values = [v.strip() for v in str(cell_value).split(";") if v.strip()]
    
    # Filter out special strings
    values = [v for v in values if not is_special_string(v)]
    
    return values

def strip_cell_value(value):
    """
    Strips leading/trailing whitespace from a cell's value.
    If the value contains semicolons, it splits the string, strips each part,
    and then rejoins them.
    """
    if pd.isnull(value):
        return value
    
    # Process as a string
    str_val = str(value)

    if ";" in str_val:
        # Handle multi-valued cells: split, strip each part, and rejoin
        cleaned_parts = [part.strip() for part in str_val.split(';')]
        return ";".join(cleaned_parts)
    else:
        # Handle single-valued cells
        return str_val.strip()

def update_gitignore(file_pattern):
    """
    Adds a file pattern to the .gitignore file in the current directory.
    Creates .gitignore if it doesn't exist. Checks for existing patterns.
    Prints diagnostic messages to STDERR.
    """
    gitignore_path = ".gitignore"
    try:
        # Case 1: .gitignore exists
        if os.path.exists(gitignore_path):
            with open(gitignore_path, 'r+') as f:
                content = f.read()
                # Check if pattern is already present, ignoring whitespace lines
                lines = [line.strip() for line in content.split('\n')]
                if file_pattern in lines:
                    print(f"INFO: Pattern '{file_pattern}' already in .gitignore.", file=sys.stderr)
                    return
                
                # Append if not found
                if content and not content.endswith('\n'):
                    f.write('\n')
                f.write(f"{file_pattern}\n")
                print(f"INFO: Added '{file_pattern}' to .gitignore.", file=sys.stderr)
        
        # Case 2: .gitignore does not exist
        else:
            with open(gitignore_path, 'w') as f:
                f.write(f"{file_pattern}\n")
            print(f"INFO: Created .gitignore and added '{file_pattern}'.", file=sys.stderr)

    except IOError as e:
        print(f"WARNING: Could not write to .gitignore file. Error: {e}", file=sys.stderr)

def parse_args():
    """Handles command-line arguments using argparse."""
    parser = argparse.ArgumentParser(
        description="Validate metadata in an Excel file or Google Sheet against 'field_definitions' sheet.",
        formatter_class=argparse.RawTextHelpFormatter
    )
    parser.add_argument(
        "excel_file",
        nargs="?",
        default="https://docs.google.com/spreadsheets/d/1me-fjDmVRktAGRvThZuA9O1VX9s_ZYwox2jDbtOhEZI/",
        help="Path to the Excel file (e.g., metadata.xlsx) or a Google Sheets URL.\nIf no file is given, the default is the AaRC metadata curation Google Sheet: https://docs.google.com/spreadsheets/d/1me-fjDmVRktAGRvThZuA9O1VX9s_ZYwox2jDbtOhEZI/"
    )
    parser.add_argument(
        "--sheets",
        type=lambda s: [f.strip() for f in s.split(",") if f.strip()],
        default=None,
        help="Optional: Comma-separated list of sheet names to validate (e.g., --sheets canids,capra)."
    )
    parser.add_argument(
        "--skip-urls",
        action="store_true",
        help="Skip external URL and NCBI TaxID validation checks."
    )
    parser.add_argument(
        "--fields",
        type=lambda s: [f.strip() for f in s.split(",") if f.strip()],
        default=None,
        help="Optional: Comma-separated list of column names to validate, e.g., --fields samp_taxon_ID,sample_age."
    )
    parser.add_argument(
        "--txt-reports",
        type=str,
        default=None,
        help="Optional: Prefix for writing tab-delimited reports to files (e.g., 'errors'). Output files will be named <PREFIX>.<SHEET_NAME>.txt"
    )
    parser.add_argument(
        "--xlsx-reports",
        type=str,
        default=None,
        help="Optional: Prefix for writing a single consolidated Excel report (e.g., 'xlsx_errors'). The output file will be named <PREFIX>.xlsx"
    )
    parser.add_argument(
        "--ignore-incomplete",
        action="store_true",
        help="Optional: Do not include incomplete entries in the output (missing required fields)."
    )
    parser.add_argument(
        "--prep-release",
        action="store_true",
        help="Optional: Create a release. Generates filtered (PASS) and raw outputs in multiple formats using the 'metAaRCive' prefix."
    )
    parser.add_argument(
        "--exclude-authors",
        type=lambda s: [a.strip() for a in s.split(",") if a.strip()],
        default=[],
        help="Optional: Comma-separated list of author names to exclude from the release metadata (e.g., \"John Doe, Jane Smith\")."
    )
    return parser.parse_args()


def main():
    # Use argparse to handle command-line arguments
    args = parse_args()
    excel_file = args.excel_file
    sheet_filters = args.sheets
    skip_urls = args.skip_urls
    selected_fields = args.fields
    
    # Updated report arguments: xlsx_report_prefix is now a string (or None)
    txt_report_prefix = args.txt_reports 
    xlsx_report_prefix = args.xlsx_reports
    flag_incomplete = not args.ignore_incomplete
    make_release_prefix = "metAaRCive" if args.prep_release else None
    excluded_authors = set(args.exclude_authors) if args.exclude_authors else set()

    # Load the high-resolution natural earth dataset containing country polygons globally
    try:
        script_dir = os.path.dirname(os.path.abspath(__file__)) if '__file__' in globals() else os.getcwd()
        local_file = os.path.join(script_dir, ".ne_10m_admin_0_countries.zip")
        
        if not os.path.exists(local_file):
            print("INFO: Downloading high-resolution Natural Earth country boundaries...", file=sys.stderr)
            url = "https://naciscdn.org/naturalearth/10m/cultural/ne_10m_admin_0_countries.zip"
            urllib.request.urlretrieve(url, local_file)
        
        world_gdf = gpd.read_file(local_file)
        
        # Standardize country name column as expected downstream
        if 'NAME' in world_gdf.columns and 'name' not in world_gdf.columns:
            world_gdf['name'] = world_gdf['NAME']
        elif 'ADMIN' in world_gdf.columns and 'name' not in world_gdf.columns:
            world_gdf['name'] = world_gdf['ADMIN']
            
        # Clean up the downloaded file after use
        if os.path.exists(local_file):
            os.remove(local_file)
            
    except Exception as e:
        print(f"WARNING: Could not load country boundary dataset: {e}", file=sys.stderr)
        world_gdf = None

    # --- Add report files to .gitignore if requested ---
    if txt_report_prefix:
        # Ignore all text reports, which will have the prefix and a .txt suffix
        # e.g., errors.sheet1.txt, errors.Validation_statistics.txt
        pattern_to_ignore = f"{txt_report_prefix}.*.txt"
        update_gitignore(pattern_to_ignore)
    if xlsx_report_prefix:
        pattern_to_ignore = f"{xlsx_report_prefix}.xlsx"
        update_gitignore(pattern_to_ignore)

    # Variable to hold the file path or file-like object for pandas
    excel_source = excel_file

    # Check if input is a Google Sheets URL and convert to export format if so
    if excel_file.startswith(("http://", "https://")) and "docs.google.com/spreadsheets" in excel_file:
        match = re.search(r"/d/([a-zA-Z0-9-_]+)", excel_file)
        if match:
            sheet_id = match.group(1)
            export_url = f"https://docs.google.com/spreadsheets/d/{sheet_id}/export?format=xlsx"
            print(f"INFO: Detected Google Sheets URL. Fetching as Excel export from: {export_url}", file=sys.stderr)
            
            try:
                # Download the file content into memory with a User-Agent to avoid bot blocking
                headers = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)'}
                req = urllib.request.Request(export_url, headers=headers)
                with urllib.request.urlopen(req) as response:
                    file_content = response.read()
                    excel_source = io.BytesIO(file_content)
            except Exception as e:
                print(f"CRITICAL ERROR: Failed to download Google Sheet. Error: {e}", file=sys.stderr)
                sys.exit(1)

    ignore_sheets = ["README", "summary", "template"]

    # Initialize dictionary to collect errors for XLSX output
    all_errors_dfs = {} 
    sheet_stats_list = []
    
    # Dictionaries to hold dataframes for release generation
    release_pass_dfs = {}
    release_raw_dfs = {}
    total_excluded_for_release = 0

    # Initialize session for API calls to improve performance
    requests_session = requests.Session()

    # Define the fixed header for the tab-delimited and DataFrame output
    REPORT_HEADER = ["Sheet", "Line", "Sample ID", "Field Name", "Error Type", "Observed Value", "Error Details", "Allowed values"]
    
    # --- Define descriptive rules for types where "Allowed values" is typically empty ---
    RULE_DESCRIPTIONS = {
        "NUMBER": "Numeric value (integer or float).",
        "DOI": "DOI format (e.g., doi.org/10.xxxx/xxx) resolving to a valid URL.",
        "ACCESSION": "BioSample prefix required (SAM[EDNC]) and format (e.g., SAMEA115399878) resolving to a valid BioSample entry.",
        "ACCESSION_MT": "Valid NCBI Nucleotide Accession (e.g., OM925842.1) found in NCBI database.",
        "ONTOLOGY_ENA_TECH": f"One of ENA allowed technologies: {', '.join(ENA_TECH_ALLOWED)}",
        "ONTOLOGY_ENA_LIB": f"One of ENA allowed library strategies: {', '.join(ENA_LIB_ALLOWED)}",
        "ONTOLOGY_COUNTRY": "NCBI-approved country (e.g., 'USA' or 'USA: state').",
        "ONTOLOGY_UBERON": "Format: term, UBERON:ID (PURL must resolve).",
        "TAXID": "Valid NCBI Taxonomy ID (integer) found via NCBI API.",
        "AGE": "Sample age value, one of: numeric value (with optional > prefix), 'Inf', or 'failed'.",
        "FREE TEXT": "Any text is allowed.",
        "FREE TEXT OPTIONAL": "Any text is allowed."
    }
    # -------------------------------------------------------------------------------------

    try:
        excel_data = pd.ExcelFile(excel_source)

        if "field_definitions" not in excel_data.sheet_names:
            print("Error: 'field_definitions' sheet is missing.", file=sys.stderr)
            sys.exit(1)

        field_definitions = pd.read_excel(excel_data, sheet_name="field_definitions")
        field_definitions = field_definitions[
            ~field_definitions.iloc[:, 0].isnull() &
            ~field_definitions.iloc[:, 0].astype(str).str.startswith("#")
        ]

        validation_rules = {}
        for _, row in field_definitions.iterrows():
            field_name = row.iloc[0]
            value_type = row["Validation type"]
            allowed_values_raw = row.get("Allowed values", None)

            # Prepare the raw string from the "Allowed values" column for output
            allowed_values_display_str = str(allowed_values_raw).strip()
            # Clean up pandas/None artifacts for display
            if allowed_values_display_str.lower() in ["nan", "none", ""]:
                allowed_values_display_str = ""

            allowed_missingness_raw = row.get("Missingness values allowed", None)
            allowed_missingness_display_str = str(allowed_missingness_raw).strip()
            if allowed_missingness_display_str.lower() in ["nan", "none", ""]:
                allowed_missingness = list(SPECIAL_STRINGS)
            else:
                allowed_missingness = [v.strip() for v in allowed_missingness_display_str.split(";")]

            if pd.notnull(field_name) and pd.notnull(value_type):
                if value_type.strip().upper() == "DOI" and "AaRC curator" not in allowed_missingness:
                    allowed_missingness.append("AaRC curator")

                validation_rules[field_name] = {
                    "value_type": value_type.strip().upper(),
                    # List of values for validation logic
                    "allowed_values": [val.strip() for val in str(allowed_values_raw).split(";")] if pd.notnull(allowed_values_raw) else None,
                    # Raw string for the output column, or a descriptive rule if empty
                    "allowed_values_display": allowed_values_display_str or RULE_DESCRIPTIONS.get(value_type.strip().upper(), ""),
                    "allowed_missingness": allowed_missingness
                }

        for sheet_name in excel_data.sheet_names:
            if sheet_name in ignore_sheets or sheet_name == "field_definitions":
                continue

            if sheet_filters and sheet_name not in sheet_filters:
                continue
            
            print(f"INFO: Starting validation for sheet: {sheet_name}", file=sys.stderr)

            try:
                sheet_data = pd.read_excel(excel_data, sheet_name=sheet_name)

                if sheet_data.empty:
                    print(f"INFO: Sheet '{sheet_name}' is empty. Skipping.", file=sys.stderr)
                    continue

                # Strip leading/trailing whitespace from all string/object columns.
                # This cleans the data in-place before validation and release.
                for col in sheet_data.select_dtypes(include=['object']).columns:
                    sheet_data[col] = sheet_data[col].apply(strip_cell_value)

                # --- Sanity check: verify all columns in the sheet are defined ---
                defined_fields_set = set(validation_rules.keys())
                sheet_columns_set = set(sheet_data.columns)
                
                undefined_columns = sheet_columns_set - defined_fields_set
                
                if undefined_columns:
                    print(f"CRITICAL ERROR: Sheet '{sheet_name}' contains columns that are not defined in 'field_definitions': {', '.join(sorted(list(undefined_columns)))}", file=sys.stderr)
                    sys.exit(1)

                # --- Sanity check: verify all defined fields are present in the sheet ---
                for defined_field in validation_rules.keys():
                    if defined_field not in sheet_data.columns:
                        print(f"WARNING: Defined field '{defined_field}' is missing from sheet '{sheet_name}'.", file=sys.stderr)

                # List to hold errors for the CURRENT sheet
                sheet_errors = [] 
                deferred_incomplete_errors = []

                # Track seen identifiers for duplicate checking.
                # mt_accession is deliberately excluded: several rows can legitimately share one GenBank accession.
                duplicate_check_cols = ["samp_name", "biosamples_accession"]
                seen_identifiers = {col: {} for col in duplicate_check_cols}

                # Determine required columns for this sheet (used for incomplete check and stats)
                required_cols = []
                for col in sheet_data.columns:
                    if selected_fields and col not in selected_fields:
                        continue
                    if col in validation_rules:
                        if validation_rules[col]["value_type"] != "FREE TEXT OPTIONAL":
                            required_cols.append(col)

                for row_idx, row in sheet_data.iterrows():
                    
                    # --- Check for Incomplete Entry ---
                    if required_cols:
                        missing_fields = [col for col in required_cols if pd.isnull(row[col])]
                        if missing_fields:
                            # Check curation_complete status
                            is_marked_complete = False
                            if "curation_complete" in sheet_data.columns:
                                val = str(row["curation_complete"])
                                if val.strip().lower() == "yes":
                                    is_marked_complete = True

                            first_column_value = row.iloc[0] if not row.empty else "N/A"
                            
                            if is_marked_complete:
                                sheet_errors.append({
                                    "Sheet": sheet_name,
                                    "Line": row_idx + 2,
                                    "Sample ID": first_column_value,
                                    "Field Name": "-",
                                    "Error Type": "Unintentionally incomplete",
                                    "Observed Value": ";".join(missing_fields),
                                    "Error Details": "curation_complete is set to 'yes', but there are missing fields, as listed here in the Observed Value column.",
                                    "Allowed values": ""
                                })
                            elif flag_incomplete:
                                deferred_incomplete_errors.append({
                                    "Sheet": sheet_name,
                                    "Line": row_idx + 2,
                                    "Sample ID": first_column_value,
                                    "Field Name": "-",
                                    "Error Type": "Incomplete entry",
                                    "Observed Value": ";".join(missing_fields),
                                    "Error Details": "There are missing fields, as listed here in the Observed Value column.",
                                    "Allowed values": ""
                                })

                    # --- Duplicate ID Check ---
                    first_column_value = row.iloc[0] if not row.empty else "N/A"
                    
                    current_samp_name = "N/A"
                    if "samp_name" in sheet_data.columns and pd.notnull(row["samp_name"]):
                        current_samp_name = str(row["samp_name"]).strip()

                    for col in duplicate_check_cols:
                        if selected_fields and col not in selected_fields:
                            continue
                        if col in sheet_data.columns:
                            cell_value = row[col]
                            if pd.notnull(cell_value):
                                clean_vals = get_clean_values(cell_value)
                                for val in clean_vals:
                                    if val in seen_identifiers[col]:
                                        prev_line, prev_samp_name = seen_identifiers[col][val]
                                        sheet_errors.append({
                                            "Sheet": sheet_name,
                                            "Line": row_idx + 2,
                                            "Sample ID": first_column_value,
                                            "Field Name": col,
                                            "Error Type": "Duplicate identifier",
                                            "Observed Value": val,
                                            "Error Details": f"The identifier {val} has already been observed, at line {prev_line} (samp_name: {prev_samp_name})",
                                            "Allowed values": ""
                                        })
                                    else:
                                        seen_identifiers[col][val] = (row_idx + 2, current_samp_name)

                    # --- Geographical Consistency Check ---
                    if "latitude" in sheet_data.columns and "longitude" in sheet_data.columns and "geo_loc_name" in sheet_data.columns and world_gdf is not None:
                        run_geo_check = True
                        if selected_fields and not any(c in selected_fields for c in ["latitude", "longitude", "geo_loc_name"]):
                            run_geo_check = False
                        
                        if run_geo_check:
                            lat_raw = row["latitude"]
                            lon_raw = row["longitude"]
                            geo_raw = row["geo_loc_name"]

                            if pd.notnull(lat_raw) and pd.notnull(lon_raw) and pd.notnull(geo_raw):
                                if not is_special_string(lat_raw) and not is_special_string(lon_raw) and not is_special_string(geo_raw):
                                    try:
                                        lat_val = float(str(lat_raw).strip())
                                        lon_val = float(str(lon_raw).strip())
                                        geo_str = str(geo_raw).strip()
                                        expected_country = geo_str.split(":", 1)[0].strip()
                                        
                                        if expected_country in COUNTRY_ALLOWED:
                                            # Geopandas uses Point(longitude, latitude)
                                            point = Point(lon_val, lat_val)
                                            strict_match = world_gdf[world_gdf.geometry.contains(point)]
                                            
                                            resolved_country = None
                                            if not strict_match.empty:
                                                ne_country = strict_match.iloc[0]['name']
                                                resolved_country = NATURALEARTH_TO_COUNTRY.get(ne_country, ne_country)
                                            
                                            # Map expected sub-regions or aliases to the parent country name used in Natural Earth
                                            expected_mapped = NATURALEARTH_TO_COUNTRY.get(expected_country, expected_country)
    
                                            # If the strict check fails or resolves to the wrong country,
                                            # check if the point is within a small buffer of the expected country.
                                            if resolved_country != expected_mapped:
                                                is_within_buffer = False
                                                # Find the geometry for the expected country
                                                expected_country_geom_df = world_gdf[world_gdf['name'].apply(lambda x: NATURALEARTH_TO_COUNTRY.get(x, x)) == expected_mapped]
                                                
                                                if not expected_country_geom_df.empty:
                                                    if resolved_country is None:
                                                        # A buffer of 50,000 meters (50 km) for oceanic points
                                                        buffer_distance_m = 50000
                                                    else:
                                                        # A buffer of 2,000 meters (2 km) for land points
                                                        buffer_distance_m = 2000
                                                    
                                                    # Create a custom Azimuthal Equidistant CRS centered exactly on the coordinate
                                                    custom_crs = f"+proj=aeqd +lat_0={lat_val} +lon_0={lon_val} +datum=WGS84 +units=m"
                                                    
                                                    # Project the expected country's geometry to this accurate metric map
                                                    projected_country = expected_country_geom_df.to_crs(custom_crs)
                                                    buffered_geom = projected_country.iloc[0].geometry.buffer(buffer_distance_m)
                                                    
                                                    # In our custom map, our starting coordinate is now exactly at the origin (0, 0)
                                                    center_point = Point(0, 0)
                                                    if buffered_geom.contains(center_point):
                                                        is_within_buffer = True
                                                
                                                # Only flag an error if the point is NOT within the buffered tolerance zone.
                                                if not is_within_buffer:
                                                    resolved_country_display = resolved_country if resolved_country else "none (oceanic?)"
                                                    sheet_errors.append({
                                                        "Sheet": sheet_name,
                                                        "Line": row_idx + 2,
                                                        "Sample ID": first_column_value,
                                                        "Field Name": "latitude;longitude;geo_loc_name",
                                                        "Error Type": "Geographical inconsistency",
                                                        "Observed Value": f"{lat_raw};{lon_raw};{geo_raw}",
                                                        "Error Details": f"Coordinates resolve to {resolved_country_display}, but country is given as {expected_country}.",
                                                        "Allowed values": ""
                                                    })

                                    except (ValueError, TypeError):
                                        pass

                    # --- Age Range Consistency Check ---
                    if "sample_age_lower" in sheet_data.columns and "sample_age_upper" in sheet_data.columns:
                        run_age_check = True
                        
                        check_cols = ["sample_age_lower", "sample_age_upper"]
                        if "sample_age" in sheet_data.columns:
                            check_cols.append("sample_age")
                            
                        if selected_fields and not any(c in selected_fields for c in check_cols):
                            run_age_check = False
                        
                        if run_age_check:
                            lower_raw = row["sample_age_lower"]
                            upper_raw = row["sample_age_upper"]
                            age_raw = row["sample_age"] if "sample_age" in sheet_data.columns else None

                            if pd.notnull(lower_raw) and pd.notnull(upper_raw):
                                lower_vals = get_clean_values(lower_raw)
                                upper_vals = get_clean_values(upper_raw)
                                age_vals = get_clean_values(age_raw) if pd.notnull(age_raw) else []
                                
                                for i, (l_val, u_val) in enumerate(zip(lower_vals, upper_vals)):
                                    l_num = None
                                    l_str = l_val[1:].strip() if l_val.startswith(">") else l_val
                                    try:
                                        l_num = float(l_str)
                                    except ValueError:
                                        pass
                                        
                                    u_num = None
                                    u_str = u_val[1:].strip() if u_val.startswith(">") else u_val
                                    try:
                                        u_num = float(u_str)
                                    except ValueError:
                                        pass

                                    if l_num is not None and u_num is not None:
                                        if u_num < l_num:
                                            sheet_errors.append({
                                                "Sheet": sheet_name,
                                                "Line": row_idx + 2,
                                                "Sample ID": first_column_value,
                                                "Field Name": "sample_age_lower;sample_age_upper",
                                                "Error Type": "Invalid age range",
                                                "Observed Value": f"{l_val};{u_val}",
                                                "Error Details": f"sample_age_upper ({u_val}) is less than sample_age_lower ({l_val}).",
                                                "Allowed values": ""
                                            })
                                        # Only check if sample_age is within the range if the range itself is valid
                                        else:
                                            if i < len(age_vals):
                                                a_val = age_vals[i]
                                                a_num = None
                                                a_str = a_val[1:].strip() if a_val.startswith(">") else a_val
                                                try:
                                                    a_num = float(a_str)
                                                except ValueError:
                                                    pass
                                                
                                                if a_num is not None:
                                                    if a_num < l_num or a_num > u_num:
                                                        sheet_errors.append({
                                                            "Sheet": sheet_name,
                                                            "Line": row_idx + 2,
                                                            "Sample ID": first_column_value,
                                                            "Field Name": "sample_age;sample_age_lower;sample_age_upper",
                                                            "Error Type": "Invalid age range",
                                                            "Observed Value": f"{l_val};{u_val};{a_val}",
                                                            "Error Details": f"sample_age ({a_val}) is not within the range defined by sample_age_lower ({l_val}) and sample_age_upper ({u_val}).",
                                                            "Allowed values": ""
                                                        })

                    for col_name, cell_value in row.items():
                        if selected_fields and col_name not in selected_fields:
                            continue

                        if col_name in validation_rules:
                            rule = validation_rules[col_name]
                            value_type = rule["value_type"]
                            allowed_values = rule["allowed_values"]
                            # Use the stored display value for the final report column
                            final_allowed_value = rule.get("allowed_values_display", "")
                            allowed_missingness = rule.get("allowed_missingness", SPECIAL_STRINGS)

                            first_column_value = row.iloc[0] if not row.empty else "N/A"

                            if pd.isnull(cell_value):
                                continue

                            # --- Missingness values check ---
                            raw_vals = [v.strip() for v in str(cell_value).split(";") if v.strip()]
                            for v in raw_vals:
                                if is_special_string(v) and v not in allowed_missingness:
                                    sheet_errors.append({
                                        "Sheet": sheet_name,
                                        "Line": row_idx + 2,
                                        "Sample ID": first_column_value,
                                        "Field Name": col_name,
                                        "Error Type": "Invalid Missingness Value",
                                        "Observed Value": v,
                                        "Error Details": "This missingness value is not allowed for this field.",
                                        "Allowed values": "; ".join(allowed_missingness)
                                    })

                            # --- Validation Logic Starts ---

                            if value_type == "FREE TEXT" or value_type == "FREE TEXT OPTIONAL":
                                pass # No validation for free text

                            elif value_type == "DEFINED VALUES":
                                values = get_clean_values(cell_value)
                                if not values: continue
                                
                                allowed_set = set([av.strip() for av in allowed_values])
                                
                                for v in values:
                                    if v.strip() not in allowed_set:
                                        sheet_errors.append({
                                            "Sheet": sheet_name,
                                            "Line": row_idx + 2,
                                            "Sample ID": first_column_value,
                                            "Field Name": col_name,
                                            "Error Type": "Invalid Defined Value",
                                            "Observed Value": v,
                                            "Error Details": "Observed value not in allowed list.",
                                            "Allowed values": final_allowed_value
                                        })

                            elif value_type == "NUMBER":
                                values = get_clean_values(cell_value)
                                if not values: continue
                                
                                for v in values:
                                    try:
                                        float(v)
                                    except (ValueError, TypeError):
                                        sheet_errors.append({
                                            "Sheet": sheet_name,
                                            "Line": row_idx + 2,
                                            "Sample ID": first_column_value,
                                            "Field Name": col_name,
                                            "Error Type": "Invalid Numeric Value",
                                            "Observed Value": v,
                                            "Error Details": "Value cannot be parsed as a number.",
                                            "Allowed values": final_allowed_value
                                        })

                            elif value_type == "AGE":
                                values = get_clean_values(cell_value)
                                if not values: continue

                                for v in values:
                                    if not is_valid_age_value(v):
                                        sheet_errors.append({
                                            "Sheet": sheet_name,
                                            "Line": row_idx + 2,
                                            "Sample ID": first_column_value,
                                            "Field Name": col_name,
                                            "Error Type": "Invalid AGE Value",
                                            "Observed Value": v,
                                            "Error Details": "Value must be a number (with optional '>' prefix), 'Inf', or 'failed'.",
                                            "Allowed values": final_allowed_value
                                        })

                            elif value_type == "DOI" and not skip_urls:
                                doi_urls = get_clean_values(cell_value)
                                if not doi_urls: continue
                                
                                url_unreachable_message = 'URL could not be reached/resolved.'

                                for original_url in doi_urls:
                                    resolved_url_for_check = None
                                    is_prefixed_correctly = False

                                    if original_url.startswith("https://doi.org/") or original_url.startswith("https://www.doi.org/"):
                                        is_prefixed_correctly = True
                                        resolved_url_for_check = original_url
                                    elif original_url.startswith("doi.org/") or original_url.startswith("www.doi.org/"):
                                        is_prefixed_correctly = True
                                        resolved_url_for_check = "https://" + original_url
                                    
                                    if not is_prefixed_correctly:
                                        sheet_errors.append({
                                            "Sheet": sheet_name,
                                            "Line": row_idx + 2,
                                            "Sample ID": first_column_value,
                                            "Field Name": col_name,
                                            "Error Type": "Invalid DOI Prefix",
                                            "Observed Value": original_url,
                                            "Error Details": "Should start with doi.org, www.doi.org, https://doi.org/ or https://www.doi.org/",
                                            "Allowed values": final_allowed_value
                                        })
                                        continue
                                    
                                    if not url_exists(resolved_url_for_check):
                                        sheet_errors.append({
                                            "Sheet": sheet_name,
                                            "Line": row_idx + 2,
                                            "Sample ID": first_column_value,
                                            "Field Name": col_name,
                                            "Error Type": "Unresolved DOI URL",
                                            "Observed Value": original_url,
                                            "Error Details": url_unreachable_message,
                                            "Allowed values": final_allowed_value
                                        })

                            elif value_type == "ACCESSION" and not skip_urls:
                                accession_values = get_clean_values(cell_value)
                                if not accession_values: continue
                                
                                INSDC_PREFIXES = ("SAME", "SAMN", "SAMD")
                                NGDC_PREFIXES = ("SAMC",)
                                
                                for accession in accession_values:
                                    
                                    # --- Check format using Regex first ---
                                    if not is_valid_biosample_accession_format(accession):
                                        sheet_errors.append({
                                            "Sheet": sheet_name,
                                            "Line": row_idx + 2,
                                            "Sample ID": first_column_value,
                                            "Field Name": col_name,
                                            "Error Type": "Invalid BioSample Accession Format",
                                            "Observed Value": accession,
                                            "Error Details": "Accession does not match required SAM[EDNC][A-Z]?####+ format.",
                                            "Allowed values": final_allowed_value
                                        })
                                        continue # Skip URL check if format is bad
                                    # --- End Check ---

                                    accession_upper = accession.upper()

                                    if not accession_upper.startswith(INSDC_PREFIXES + NGDC_PREFIXES):
                                        # This should be caught by the regex check, but kept as a fallback.
                                        sheet_errors.append({
                                            "Sheet": sheet_name,
                                            "Line": row_idx + 2,
                                            "Sample ID": first_column_value,
                                            "Field Name": col_name,
                                            "Error Type": "Unrecognized BioSample Accession Prefix",
                                            "Observed Value": accession,
                                            "Error Details": f"Unrecognized accession prefix.",
                                            "Allowed values": final_allowed_value
                                        })
                                        continue

                                    outcome, archive_label = biosample_exists(accession_upper)
                                    if outcome == "not_found":
                                        sheet_errors.append({
                                            "Sheet": sheet_name,
                                            "Line": row_idx + 2,
                                            "Sample ID": first_column_value,
                                            "Field Name": col_name,
                                            "Error Type": "Unresolved BioSample Accession",
                                            "Observed Value": accession,
                                            "Error Details": f"Not found in {archive_label}.",
                                            "Allowed values": final_allowed_value
                                        })
                                    elif outcome == "unreachable":
                                        sheet_errors.append({
                                            "Sheet": sheet_name,
                                            "Line": row_idx + 2,
                                            "Sample ID": first_column_value,
                                            "Field Name": col_name,
                                            "Error Type": "BioSample Lookup Failed",
                                            "Observed Value": accession,
                                            "Error Details": f"Could not reach {archive_label} to verify this accession (network error or service unavailable). Re-run validation later.",
                                            "Allowed values": final_allowed_value
                                        })

                            elif value_type == "ACCESSION_MT" and not skip_urls:
                                accession_values = get_clean_values(cell_value)
                                if not accession_values: continue
                                
                                for accession in accession_values:
                                    if not accession_mt_exists(accession):
                                        sheet_errors.append({
                                            "Sheet": sheet_name,
                                            "Line": row_idx + 2,
                                            "Sample ID": first_column_value,
                                            "Field Name": col_name,
                                            "Error Type": "Unresolved NCBI Nucleotide Accession",
                                            "Observed Value": accession,
                                            "Error Details": "Record not found in NCBI Nucleotide database.",
                                            "Allowed values": final_allowed_value
                                        })
                                

                            elif value_type == "ONTOLOGY_ENA_TECH":
                                values = get_clean_values(cell_value)
                                if not values: continue
                                
                                for v in values:
                                    if not is_valid_ena_tech(v):
                                        sheet_errors.append({
                                            "Sheet": sheet_name,
                                            "Line": row_idx + 2,
                                            "Sample ID": first_column_value,
                                            "Field Name": col_name,
                                            "Error Type": "Invalid ENA Technology",
                                            "Observed Value": v,
                                            "Error Details": "Observed value not in ENA allowed platform list.",
                                            "Allowed values": final_allowed_value
                                        })

                            elif value_type == "ONTOLOGY_ENA_LIB":
                                values = get_clean_values(cell_value)
                                if not values: continue
                                
                                for v in values:
                                    if not is_valid_ena_lib(v):
                                        sheet_errors.append({
                                            "Sheet": sheet_name,
                                            "Line": row_idx + 2,
                                            "Sample ID": first_column_value,
                                            "Field Name": col_name,
                                            "Error Type": "Invalid ENA Library Strategy",
                                            "Observed Value": v,
                                            "Error Details": "Observed value not in ENA allowed library strategies list.",
                                            "Allowed values": final_allowed_value
                                        })

                            elif value_type == "ONTOLOGY_COUNTRY":
                                values = get_clean_values(cell_value)
                                if not values: continue
                                
                                for v in values:
                                    if not is_valid_country(v):
                                        sheet_errors.append({
                                            "Sheet": sheet_name,
                                            "Line": row_idx + 2,
                                            "Sample ID": first_column_value,
                                            "Field Name": col_name,
                                            "Error Type": "Invalid Country",
                                            "Observed Value": v,
                                            "Error Details": "Country part is not in NCBI allowed list.",
                                            "Allowed values": final_allowed_value
                                        })

                            elif value_type == "ONTOLOGY_UBERON" and not skip_urls:
                                values = get_clean_values(cell_value)
                                if not values: continue
                                
                                for entry in values:
                                    parts = [p.strip() for p in entry.split(",", 1)]

                                    if len(parts) != 2:
                                        sheet_errors.append({
                                            "Sheet": sheet_name,
                                            "Line": row_idx + 2,
                                            "Sample ID": first_column_value,
                                            "Field Name": col_name,
                                            "Error Type": "UBERON Format Error",
                                            "Observed Value": entry,
                                            "Error Details": 'Incorrect format. Expected: "term, UBERON:ID".',
                                            "Allowed values": final_allowed_value
                                        })
                                        continue

                                    uberon_id_raw = parts[1].strip() 
                                    
                                    if not uberon_id_raw.startswith("UBERON:"):
                                        sheet_errors.append({
                                            "Sheet": sheet_name,
                                            "Line": row_idx + 2,
                                            "Sample ID": first_column_value,
                                            "Field Name": col_name,
                                            "Error Type": "UBERON ID Prefix Error",
                                            "Observed Value": entry,
                                            "Error Details": 'ID part does not start with "UBERON:".',
                                            "Allowed values": final_allowed_value
                                        })
                                        continue
                                    
                                    is_valid, err_detail, ontology_label = check_uberon_term_ols(uberon_id_raw, requests_session)

                                    if not is_valid:
                                        sheet_errors.append({
                                            "Sheet": sheet_name,
                                            "Line": row_idx + 2,
                                            "Sample ID": first_column_value,
                                            "Field Name": col_name,
                                            "Error Type": "Unresolved or Obsolete UBERON Term",
                                            "Observed Value": entry,
                                            "Error Details": err_detail,
                                            "Allowed values": final_allowed_value
                                        })
                                        continue

                                    # Compare the supplied term name with the official OLS label (case- and whitespace-insensitive)
                                    term_name = " ".join(parts[0].split()).lower()
                                    if ontology_label and term_name != " ".join(ontology_label.split()).lower():
                                        sheet_errors.append({
                                            "Sheet": sheet_name,
                                            "Line": row_idx + 2,
                                            "Sample ID": first_column_value,
                                            "Field Name": col_name,
                                            "Error Type": "UBERON name and term mismatch",
                                            "Observed Value": entry,
                                            "Error Details": f'Term name "{parts[0]}" does not match the UBERON label for {uberon_id_raw}: "{ontology_label}".',
                                            "Allowed values": final_allowed_value
                                        })
                            
                            elif value_type == "TAXID" and not skip_urls:
                                raw_taxids = get_clean_values(cell_value)
                                if not raw_taxids: continue
                                
                                taxids = []
                                for raw_id in raw_taxids:
                                    # Handle pandas reading integers as floats (e.g., 9606.0)
                                    if raw_id.endswith(".0"):
                                        taxids.append(raw_id[:-2])
                                    else:
                                        taxids.append(raw_id)
                                        
                                for taxid in taxids:
                                    if not taxid_exists(taxid):
                                        sheet_errors.append({
                                            "Sheet": sheet_name,
                                            "Line": row_idx + 2,
                                            "Sample ID": first_column_value,
                                            "Field Name": col_name,
                                            "Error Type": "Unresolved NCBI TaxID",
                                            "Observed Value": taxid,
                                            "Error Details": "Taxonomy ID could not be found via NCBI API.",
                                            "Allowed values": final_allowed_value
                                        })

                # Append deferred incomplete errors to the end of the list
                sheet_errors.extend(deferred_incomplete_errors)

                # --- Calculate Statistics for the Sheet ---
                total_entries = len(sheet_data)
                
                # Calculate complete entries: defined as having any value in every field that is not FREE TEXT OPTIONAL
                # (required_cols is already calculated above)
                if required_cols:
                    # Boolean Series indicating if each row is complete
                    is_complete = sheet_data[required_cols].notnull().all(axis=1)
                else:
                    is_complete = pd.Series([True] * total_entries, index=sheet_data.index)
                
                num_complete = is_complete.sum()

                # Determine if rows are marked as curation complete
                if "curation_complete" in sheet_data.columns:
                    cc_series = sheet_data["curation_complete"].astype(str).str.strip().str.lower()
                    is_marked_yes = cc_series == "yes"
                else:
                    is_marked_yes = pd.Series([False] * total_entries, index=sheet_data.index)

                # Calculate unintentionally incomplete
                num_unintentionally_incomplete = 0
                if required_cols:
                    is_incomplete = ~is_complete
                    num_unintentionally_incomplete = (is_incomplete & is_marked_yes).sum()

                # Calculate entries without errors
                lines_with_errors = set(err["Line"] for err in sheet_errors)
                # Boolean Series indicating if each row is clean (no errors)
                is_clean = pd.Series([(i + 2) not in lines_with_errors for i in sheet_data.index], index=sheet_data.index)
                num_clean = is_clean.sum()
                
                # Calculate "Needs completion tickoff"
                # Complete AND Clean AND NOT marked yes
                num_needs_tickoff = (is_complete & is_clean & (~is_marked_yes)).sum()

                # Calculate PASS: Complete AND Clean AND Marked Yes
                num_pass = (is_complete & is_clean & is_marked_yes).sum()

                # Calculate fraction
                frac_pass = (num_pass / total_entries) if total_entries > 0 else 0.0
                
                # Collect data for release if requested
                if make_release_prefix:
                    def has_valid_val(col_name):
                        if col_name not in sheet_data.columns:
                            return pd.Series(False, index=sheet_data.index)
                        return sheet_data[col_name].apply(
                            lambda x: pd.notnull(x) and 
                                      str(x).strip().lower() not in ["nan", "none", ""] and 
                                      len(get_clean_values(x)) > 0
                        )

                    release_mask = (has_valid_val("nuclear_reference") | has_valid_val("mt_reference")) & \
                                   (has_valid_val("biosamples_accession") | has_valid_val("mt_accession"))
                    
                    total_excluded_for_release += (~release_mask).sum()

                    pass_mask = (is_complete & is_clean & is_marked_yes & release_mask)
                    release_pass_dfs[sheet_name] = sheet_data[pass_mask].copy()
                    release_raw_dfs[sheet_name] = sheet_data[release_mask].copy()

                sheet_stats_list.append({
                    "Sheet": sheet_name,
                    "Entries": total_entries,
                    "Complete": num_complete,
                    "Unintentionally incomplete": num_unintentionally_incomplete,
                    "Needs completion tickoff": num_needs_tickoff,
                    "Error-free": num_clean,
                    "PASS": num_pass,
                    "PASS fraction": frac_pass,
                    "Total errors": len(sheet_errors),
                })

                # Add "Needs completion tickoff" entries to the error list for reporting
                # (Done after stats calculation so they don't count towards "Total errors" or affect "Clean" status)
                tickoff_rows = sheet_data[is_complete & is_clean & (~is_marked_yes)]
                for idx, row in tickoff_rows.iterrows():
                    first_column_value = row.iloc[0] if not row.empty else "N/A"
                    obs_val = ""
                    if "curation_complete" in sheet_data.columns:
                        val = row["curation_complete"]
                        if pd.notnull(val):
                            obs_val = str(val)
                    
                    sheet_errors.append({
                        "Sheet": sheet_name,
                        "Line": idx + 2,
                        "Sample ID": first_column_value,
                        "Field Name": "curation_complete",
                        "Error Type": "Needs completion tickoff",
                        "Observed Value": obs_val,
                        "Error Details": "Entry is complete and error-free, but curation_complete is not set to 'yes'",
                        "Allowed values": ""
                    })
                
                # Sort errors: "Incomplete entry" last, then by line number
                sheet_errors.sort(key=lambda x: (x["Error Type"] == "Incomplete entry", x["Line"]))

                # --- Handle Error Reporting for the current sheet ---
                
                # 1. Store for XLSX output if requested (using prefix check)
                if xlsx_report_prefix:
                    error_df = pd.DataFrame(sheet_errors, columns=REPORT_HEADER)
                    # Ensure sheet name is safe for Excel sheet name limit (31 chars)
                    safe_sheet_name = sheet_name[:31]
                    all_errors_dfs[safe_sheet_name] = error_df
                    if sheet_errors:
                        print(f"REPORT: Sheet '{sheet_name}' validation complete with {len(sheet_errors)} error(s). Errors stored for XLSX report.", file=sys.stderr)
                    else:
                        print(f"REPORT: Sheet '{sheet_name}' validation passed. Empty error sheet stored for XLSX report.", file=sys.stderr)
                
                # 2. Handle TXT output if requested
                if txt_report_prefix:
                    report_filename = f"{txt_report_prefix}.{sheet_name}.txt"
                    report_destination_name = report_filename
                    
                    try:
                        with open(report_filename, 'w') as error_file:
                            if sheet_errors:
                                print(f"REPORT: Sheet '{sheet_name}' validation complete with {len(sheet_errors)} error(s). Outputting to {report_destination_name}.", file=sys.stderr)
                            else:
                                print(f"REPORT: Sheet '{sheet_name}' validation passed. Outputting empty report to {report_destination_name}.", file=sys.stderr)
                            
                            # Print the header line
                            print('\t'.join(REPORT_HEADER), file=error_file)

                            for err in sheet_errors:
                                # Construct the tab-delimited line
                                line = '\t'.join(str(err.get(h, "")).replace('\t', ' ').replace('\n', ' ') for h in REPORT_HEADER)
                                print(line, file=error_file)
                    except IOError as e:
                        print(f"Warning: Could not open report file '{report_filename}'. Error: {e}", file=sys.stderr)
                        
                # 3. Handle STDOUT (default behavior if no file output flags are used)
                if not txt_report_prefix and not xlsx_report_prefix:
                    if sheet_errors:
                        print(f"REPORT: Sheet '{sheet_name}' validation complete with {len(sheet_errors)} error(s). Outputting to STDOUT.", file=sys.stderr)
                        print('\t'.join(REPORT_HEADER), file=sys.stdout)
                        for err in sheet_errors:
                            line = '\t'.join(str(err.get(h, "")).replace('\t', ' ').replace('\n', ' ') for h in REPORT_HEADER)
                            print(line, file=sys.stdout)
                    else:
                        print(f"INFO: Sheet '{sheet_name}' validation passed. No errors found.", file=sys.stderr)

            except Exception as e:
                print(f"Error reading or processing sheet '{sheet_name}': {e}", file=sys.stderr)


    except FileNotFoundError:
        print(f"Error: The file '{excel_file}' was not found.", file=sys.stderr)
        sys.exit(1)
    except Exception as e:
        print(f"Error reading the Excel file: {e}", file=sys.stderr)
        sys.exit(1)

    # --- Process and Output Statistics ---
    STATS_HEADER = ["Sheet", "Entries", "Complete", "Error-free", "PASS", "PASS fraction", "Total errors", "Unintentionally incomplete", "Needs completion tickoff"]
    stats_df = pd.DataFrame(sheet_stats_list, columns=STATS_HEADER)

    if not stats_df.empty:
        # Calculate summary row
        numeric_cols = ["Entries", "Complete", "Unintentionally incomplete", "Needs completion tickoff", "Error-free", "PASS", "Total errors"]
        sums = stats_df[numeric_cols].sum()
        
        total_entries = sums["Entries"]
        total_cc = sums["PASS"]
        total_frac = (total_cc / total_entries) if total_entries > 0 else 0.0
        
        summary_row = pd.DataFrame([{
            "Sheet": "Summary",
            "Entries": int(sums["Entries"]),
            "Complete": int(sums["Complete"]),
            "Unintentionally incomplete": int(sums["Unintentionally incomplete"]),
            "Needs completion tickoff": int(sums["Needs completion tickoff"]),
            "Error-free": int(sums["Error-free"]),
            "PASS": int(sums["PASS"]),
            "PASS fraction": total_frac,
            "Total errors": int(sums["Total errors"])
        }])
        
        stats_df = pd.concat([stats_df, summary_row], ignore_index=True)

    if txt_report_prefix:
        stats_filename = f"{txt_report_prefix}.Validation_statistics.txt"
        try:
            stats_df.to_csv(stats_filename, sep='\t', index=False, float_format='%.2f')
            print(f"REPORT: Validation statistics written to {stats_filename}", file=sys.stderr)
        except IOError as e:
            print(f"Warning: Could not open stats file '{stats_filename}'. Error: {e}", file=sys.stderr)

    if xlsx_report_prefix:
        # Prepend the statistics dataframe to the dictionary so it becomes the first sheet
        new_dfs = {"Validation statistics": stats_df}
        new_dfs.update(all_errors_dfs)
        all_errors_dfs = new_dfs

    if not txt_report_prefix and not xlsx_report_prefix and not stats_df.empty:
        print("\n--- Validation Statistics ---", file=sys.stdout)
        print(stats_df.to_string(index=False, float_format=lambda x: "{:.2f}".format(x)), file=sys.stdout)
        print("-----------------------------\n", file=sys.stdout)

    # --- Final step: Write consolidated XLSX report if requested (using prefix) ---
    if xlsx_report_prefix and all_errors_dfs:
        xlsx_filename = f"{xlsx_report_prefix}.xlsx"
        print(f"\nINFO: Writing consolidated XLSX report to {xlsx_filename}...", file=sys.stderr)
        
        try:
            # Use ExcelWriter to manage multiple sheets
            with pd.ExcelWriter(xlsx_filename, engine='xlsxwriter') as writer:
                workbook = writer.book
                summary_border_fmt = workbook.add_format({'top': 2}) # Thick top border
                legend_header_fmt = workbook.add_format({'bold': True})
                fraction_fmt = workbook.add_format({'num_format': '0.00'})
                summary_fraction_fmt = workbook.add_format({'top': 2, 'num_format': '0.00'})

                for sheet_name, df in all_errors_dfs.items():
                    # Write each DataFrame to a sheet named after the input sheet
                    # Sheet names are already trimmed to 31 chars
                    df.to_excel(writer, sheet_name=sheet_name, index=False)

                    if sheet_name == "Validation statistics" and not df.empty:
                        worksheet = writer.sheets[sheet_name]
                        
                        # Apply number format to "PASS fraction" column
                        pass_frac_col_idx = -1
                        if "PASS fraction" in df.columns:
                            pass_frac_col_idx = df.columns.get_loc("PASS fraction")
                            # Apply format to the column (width=None keeps default)
                            worksheet.set_column(pass_frac_col_idx, pass_frac_col_idx, None, fraction_fmt)

                        # The summary row is the last row of the dataframe
                        # Excel row index = len(df) (since header is row 0)
                        summary_row_idx = len(df)
                        
                        # Apply the border format to the summary row cells
                        for col_idx, value in enumerate(df.iloc[-1]):
                            val_to_write = value if pd.notnull(value) else ""
                            
                            # Use specific format for the fraction column in the summary row
                            if col_idx == pass_frac_col_idx:
                                worksheet.write(summary_row_idx, col_idx, val_to_write, summary_fraction_fmt)
                            else:
                                worksheet.write(summary_row_idx, col_idx, val_to_write, summary_border_fmt)
                        
                        # Add Legend
                        legend_start_row = summary_row_idx + 2
                        legend_content = [
                            ["Column", "Meaning"],
                            ["Sheet", "Name of the sheet validated"],
                            ["Entries", "Total number of rows in the sheet"],
                            ["Complete", "Entries with values in all required columns"],
                            ["Error-free", "Entries with no validation errors"],
                            ["PASS", "Entries that are complete, error-free, and marked 'curation_complete'='yes'"],
                            ["PASS fraction", "Fraction of entries that are PASS"],
                            ["Total errors", "Total count of validation errors found"],
                            ["Unintentionally incomplete", "Entries marked 'curation_complete'='yes' but missing required fields"],
                            ["Needs completion tickoff", "Entries that are complete and error-free and so would PASS, but are not marked 'curation_complete'='yes'"]
                        ]
                        
                        for i, (col_name, meaning) in enumerate(legend_content):
                            if i == 0:
                                worksheet.write(legend_start_row + i, 0, col_name, legend_header_fmt)
                                worksheet.write(legend_start_row + i, 1, meaning, legend_header_fmt)
                            else:
                                worksheet.write(legend_start_row + i, 0, col_name)
                                worksheet.write(legend_start_row + i, 1, meaning)

                        # Add Error Type Summary
                        error_summary_start_row = legend_start_row + len(legend_content) + 2
                        
                        error_type_counts = {}
                        for s_name, err_df in all_errors_dfs.items():
                            if s_name != "Validation statistics" and not err_df.empty:
                                if "Error Type" in err_df.columns:
                                    counts = err_df["Error Type"].value_counts()
                                    for err_type, count in counts.items():
                                        error_type_counts[err_type] = error_type_counts.get(err_type, 0) + count
                                        
                        if error_type_counts:
                            worksheet.write(error_summary_start_row, 0, "Error Type", legend_header_fmt)
                            worksheet.write(error_summary_start_row, 1, "Number", legend_header_fmt)
                            
                            row_offset = 1
                            for err_type, count in sorted(error_type_counts.items(), key=lambda x: x[1], reverse=True):
                                worksheet.write(error_summary_start_row + row_offset, 0, err_type)
                                worksheet.write(error_summary_start_row + row_offset, 1, count)
                                row_offset += 1

            print(f"INFO: XLSX report successfully created: {xlsx_filename}", file=sys.stderr)
        except Exception as e:
            print(f"CRITICAL ERROR: Failed to write XLSX report to {xlsx_filename}. Error: {e}", file=sys.stderr)

    # --- Release Generation ---
    if make_release_prefix:
        print(f"\nINFO: Generating release files with prefix '{make_release_prefix}'...", file=sys.stderr)
        print(f"RELEASE: Excluded {total_excluded_for_release} entries for missing reference or accession values.", file=sys.stderr)
        
        # Create directories
        base_dir = "."
        raw_dir = os.path.join(base_dir, "raw")
        try:
            if os.path.exists(raw_dir):
                for f in os.listdir(raw_dir):
                    f_path = os.path.join(raw_dir, f)
                    if os.path.isfile(f_path):
                        os.remove(f_path)
            os.makedirs(raw_dir, exist_ok=True)
        except OSError as e:
            print(f"CRITICAL ERROR: Failed to create release directories. Error: {e}", file=sys.stderr)
            sys.exit(1)

        def write_release_set(dfs_dict, prefix, directory, is_raw=False):
            suffix = ".raw" if is_raw else ""
            
            # Create subdirectory for individual sheets
            individual_dir = os.path.join(directory, "individual-sheets")
            try:
                if os.path.exists(individual_dir):
                    for f in os.listdir(individual_dir):
                        f_path = os.path.join(individual_dir, f)
                        if os.path.isfile(f_path):
                            os.remove(f_path)
                os.makedirs(individual_dir, exist_ok=True)
            except OSError as e:
                print(f"ERROR: Failed to create directory {individual_dir}: {e}", file=sys.stderr)

            # 1. Concatenate all sheets
            if dfs_dict:
                all_df = pd.concat(dfs_dict.values(), ignore_index=True)
            else:
                all_df = pd.DataFrame()

            # 2. Text Output - Concatenated
            txt_all_filename = f"{prefix}{suffix}.txt"
            txt_all_path = os.path.join(directory, txt_all_filename)
            try:
                all_df.to_csv(txt_all_path, sep='\t', index=False)
                print(f"RELEASE: Written {txt_all_path}", file=sys.stderr)
            except Exception as e:
                print(f"ERROR: Failed to write {txt_all_path}: {e}", file=sys.stderr)

            # 3. Text Output - Individual Sheets
            for s_name, df in dfs_dict.items():
                if not df.empty:
                    txt_filename = f"{prefix}{suffix}.{s_name}.txt"
                    txt_path = os.path.join(individual_dir, txt_filename)
                    try:
                        df.to_csv(txt_path, sep='\t', index=False)
                    except Exception as e:
                        print(f"ERROR: Failed to write {txt_path}: {e}", file=sys.stderr)

        # Write Primary (PASS)
        write_release_set(release_pass_dfs, make_release_prefix, base_dir, is_raw=False)
        
        # Write Raw
        write_release_set(release_raw_dfs, make_release_prefix, raw_dir, is_raw=True)

        # Collect curators for .zenodo.json and README.md
        curators = set()
        for df in release_raw_dfs.values():
            if "curated_by" in df.columns:
                for val in df["curated_by"].dropna():
                    for n in str(val).split(';'):
                        cleaned_name = n.strip()
                        # Filter out empty strings, special strings, and explicitly excluded authors
                        if cleaned_name and not is_special_string(cleaned_name) and cleaned_name not in excluded_authors:
                            curators.add(cleaned_name)

        # Write .zenodo.json
        zenodo_filename = ".zenodo.json"
        zenodo_path = os.path.join(base_dir, zenodo_filename)
        
        def _normalize_name(name):
            # Replace non-alphanumeric characters with spaces, lowercase, and sort the words
            # This ensures robust matching (e.g., "Doe, Jane" will match "Jane Doe")
            return tuple(sorted(re.sub(r'[^\w\s]', ' ', name.lower()).split()))

        existing_authors = {}
        zenodo_existing = None
        if os.path.exists(zenodo_path):
            try:
                with open(zenodo_path, 'r', encoding="utf-8") as f:
                    zenodo_existing = json.load(f)
                
                for creator in zenodo_existing.get("creators", []):
                    if "name" in creator:
                        norm_name = _normalize_name(creator["name"].replace(",", " "))
                        existing_authors[norm_name] = creator
            except Exception as e:
                print(f"WARNING: Could not parse existing .zenodo.json for author names. Proceeding with default parsing. Error: {e}", file=sys.stderr)

        creators = []
        if zenodo_existing is not None:
            creators = zenodo_existing.get("creators", [])

            for curator in sorted(curators):
                norm_curator = _normalize_name(curator)
                if norm_curator not in existing_authors:
                    # Default parsing for newly introduced authors
                    parts = curator.split()
                    if len(parts) == 1:
                        name = parts[0]
                    elif len(parts) > 1:
                        given_names = parts[0]
                        family_name = " ".join(parts[1:])
                        name = f"{family_name}, {given_names}"
                    new_creator = {"name": name}
                    creators.append(new_creator)
                    existing_authors[norm_curator] = new_creator
                    print(f"RELEASE: Added new author '{name}' to .zenodo.json", file=sys.stderr)

            # Sort the creators list alphabetically by name (which starts with the last name)
            creators.sort(key=lambda x: x.get("name", "").lower())

            zenodo_data = zenodo_existing
            zenodo_data["creators"] = creators

            try:
                with open(zenodo_path, "w", encoding="utf-8") as f:
                    json.dump(zenodo_data, f, indent=2, ensure_ascii=False)
                print(f"RELEASE: Updated creators in existing {zenodo_path}", file=sys.stderr)
            except Exception as e:
                print(f"ERROR: Failed to write {zenodo_path}: {e}", file=sys.stderr)

        # --- Prepare data for README summary ---
        release_summary_df = pd.DataFrame() # Initialize empty
        if not stats_df.empty:
            try:
                summary_rows = []
                
                for _, row in stats_df.iterrows():
                    sheet_name = row["Sheet"]
                    if sheet_name == "Summary":
                        continue
                    
                    df_pass = release_pass_dfs.get(sheet_name)
                    df_raw = release_raw_dfs.get(sheet_name)
                    
                    entries_released = len(df_pass) if df_pass is not None else 0
                    entries_raw = len(df_raw) if df_raw is not None else 0
                    
                    # Calculate additional stats from the release dataframes
                    nuc_count = 0
                    mt_count = 0
                    sheet_dois = set()
                    
                    if df_pass is not None and not df_pass.empty:
                        if "nuclear_reference" in df_pass.columns:
                            for val in df_pass["nuclear_reference"]:
                                cleaned = get_clean_values(val)
                                if cleaned:
                                    nuc_count += 1
                                    for item in cleaned:
                                        sheet_dois.update([x.strip() for x in item.split(':') if x.strip()])
                        
                        if "mt_reference" in df_pass.columns:
                            for val in df_pass["mt_reference"]:
                                cleaned = get_clean_values(val)
                                if cleaned:
                                    mt_count += 1
                                    for item in cleaned:
                                        sheet_dois.update([x.strip() for x in item.split(':') if x.strip()])
                    
                    summary_rows.append({
                        "Sheet": sheet_name,
                        "Entries released": entries_released,
                        "Nuclear data": nuc_count,
                        "Mitochondrial data": mt_count,
                        "Papers": len(sheet_dois),
                        "Entries raw": entries_raw
                    })
                
                cols = ["Sheet", "Entries released", "Nuclear data", "Mitochondrial data", "Papers", "Entries raw"]
                release_summary_df = pd.DataFrame(summary_rows, columns=cols)
                
                if not release_summary_df.empty:
                    sums = release_summary_df[cols[1:]].sum()
                    summary_data = {"Sheet": "Summary"}
                    for c in cols[1:]:
                        summary_data[c] = int(sums[c])
                    
                    summary_row = pd.DataFrame([summary_data])
                    release_summary_df = pd.concat([release_summary_df, summary_row], ignore_index=True)
            except Exception as e:
                print(f"ERROR: Failed to generate release summary data for README: {e}", file=sys.stderr)

        # Update README.md
        readme_filename = "README.md"
        readme_path = os.path.join(base_dir, readme_filename)
        
        if not os.path.exists(readme_path):
            print(f"INFO: '{readme_filename}' not found. No information is printed to it.", file=sys.stderr)
        else:
            try:
                with open(readme_path, 'r') as f:
                    readme_content = f.read()

                # --- Summary of curated metadata section ---
                summary_content = "## **Summary of curated metadata**\n\n"
                if not release_summary_df.empty:
                    header = "| " + " | ".join(release_summary_df.columns) + " |\n"
                    separator = "|---" * len(release_summary_df.columns) + "|\n"
                    summary_content += header
                    summary_content += separator
                    for _, row in release_summary_df.iterrows():
                        row_str = "| " + " | ".join(str(x) for x in row.values) + " |\n"
                        summary_content += row_str
                else:
                    summary_content += "No summary data available.\n"

                # --- Field definitions section ---
                field_content = "## **Field definitions**\n\n"
                field_content += "| Field | Description |\n"
                field_content += "|---|---|\n"
                
                field_col_name = field_definitions.columns[0]
                if 'Description' in field_definitions.columns:
                    for _, row in field_definitions.iterrows():
                        field_name = row[field_col_name]
                        description = row['Description']
                        description_str = str(description).replace('|', '\|') if pd.notnull(description) else ""
                        field_content += f"| {field_name} | {description_str} |\n"
                else:
                    print("WARNING: 'Description' column not found in 'field_definitions' sheet. Cannot generate Field definitions table for README.md.", file=sys.stderr)

                # --- Contributors section ---
                contrib_content = "## **Contributors**\n\n"
                if creators:
                    contributor_names = []
                    for c in creators:
                        raw_name = c.get("name", "")
                        if "," in raw_name:
                            parts = raw_name.split(",", 1)
                            formatted_name = f"{parts[1].strip()} {parts[0].strip()}"
                        else:
                            formatted_name = raw_name.strip()
                        if formatted_name:
                            contributor_names.append(formatted_name)
                    contrib_content += ", ".join(contributor_names) + "\n"
                else:
                    contrib_content += "No contributors listed.\n"

                # Helper to update or append sections
                def update_section(text, header_title, new_text):
                    # Matches the header line exactly up to the next "## " or the end of the file
                    pattern = r'(?m)^' + re.escape(header_title) + r'.*?(?=^## |\Z)'
                    if re.search(pattern, text, flags=re.DOTALL):
                        return re.sub(pattern, new_text, text, flags=re.DOTALL)
                    else:
                        return text.rstrip() + "\n\n\n" + new_text

                readme_content = update_section(readme_content, "## **Summary of curated metadata**", summary_content.strip() + "\n\n")
                readme_content = update_section(readme_content, "## **Field definitions**", field_content.strip() + "\n\n")
                readme_content = update_section(readme_content, "## **Contributors**", contrib_content.strip() + "\n\n")

                # Write the final README.md
                with open(readme_path, 'w') as f:
                    f.write(readme_content)
                print(f"RELEASE: Updated {readme_path}", file=sys.stderr)

            except Exception as e:
                print(f"ERROR: Failed to update {readme_path}: {e}", file=sys.stderr)

if __name__ == "__main__":
    main()