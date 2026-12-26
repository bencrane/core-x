"""National SLED & State DOT portal discovery and registry seeding worker.

Discovers and registers active public procurement sources into `ops.sled_sources`:
  - Phase 1 State DOT letting feeds (12 DOT sources across TX, CA, FL, OH, IL, VA, WA, NC, MI, GA, OK, NY)
  - Phase 1 State Roll-Up procurement portals (GA, TX, VA, CA, UT, DE, IL, SC)
  - Socrata Open-Data municipal/county/state solicitation & bid-tab views (curated + catalog API discovery)
  - Bonfire (`*.bonfirehub.com`) multi-tenant public portals (CertSpotter + HackerTarget + urlscan + major US public buyers, verified via RateGovernor)
  - PlanetBids (`pbsystem.planetbids.com/portal/<id>`) multi-tenant agency portals (Wayback CDX enumeration)
  - OpenGov (`procurement.opengov.com/portal/<slug>`) multi-tenant agency portals (Wayback CDX enumeration)
"""

from __future__ import annotations

import re
import time
from typing import Any

import requests

from pipelines._lib.rate_governor import BROWSER_UA, RateGovernor, ThrottleHalt
from pipelines.sled_procurement.http_client import dns_resolves, governed_call
from pipelines.sled_procurement.ledger import SourceSpec, upsert_sources
from pipelines.sled_procurement.normalize import py_name_norm

_BONFIRE_SKIP_PREFIXES = (
    "account",
    "vendor",
    "support",
    "help",
    "status",
    "mail",
    "email",
    "api",
    "cdn",
    "static",
    "staging",
    "test",
    "demo",
    "sandbox",
    "dev",
    "qa",
    "uat",
    "www",
    "login",
    "auth",
    "sso",
    "blog",
    "info",
    "go",
    "learn",
)

# High-capex US cities, counties, transit agencies, airports, ports, water districts & states
# tested politely against https://<slug>.bonfirehub.com/PublicPortal/getOpenPublicOpportunitiesSectionData
CANDIDATE_BONFIRE_SLUGS: tuple[tuple[str, str | None, str, str], ...] = (
    ("fortworthtexas", "TX", "municipal", "general_government"),
    ("utah", "UT", "state_agency", "general_government"),
    ("dart", "TX", "special_district", "transit"),
    ("actransit", "CA", "special_district", "transit"),
    ("acwd", "CA", "special_district", "water_sewer"),
    ("adacounty", "ID", "county", "general_government"),
    ("akronohio", "OH", "municipal", "general_government"),
    ("alamedactc", "CA", "special_district", "transit"),
    ("alexandriava", "VA", "municipal", "general_government"),
    ("alleghenycounty", "PA", "county", "general_government"),
    ("alleghenycountydpw", "PA", "county", "general_government"),
    ("houstontx", "TX", "municipal", "general_government"),
    ("harriscounty", "TX", "county", "general_government"),
    ("portofhouston", "TX", "special_district", "port"),
    ("dfwairport", "TX", "special_district", "airport"),
    ("ntmwd", "TX", "special_district", "water_sewer"),
    ("trinityriver", "TX", "special_district", "water_sewer"),
    ("dallas", "TX", "municipal", "general_government"),
    ("dallascityhall", "TX", "municipal", "general_government"),
    ("dallascounty", "TX", "county", "general_government"),
    ("tarrantcounty", "TX", "county", "general_government"),
    ("bexar", "TX", "county", "general_government"),
    ("traviscountytx", "TX", "county", "general_government"),
    ("austintexas", "TX", "municipal", "general_government"),
    ("sanantonio", "TX", "municipal", "general_government"),
    ("elpasotexas", "TX", "municipal", "general_government"),
    ("corpuschristi", "TX", "municipal", "general_government"),
    ("plano", "TX", "municipal", "general_government"),
    ("arlingtontx", "TX", "municipal", "general_government"),
    ("friscotexas", "TX", "municipal", "general_government"),
    ("mckinneytexas", "TX", "municipal", "general_government"),
    ("dentoncounty", "TX", "county", "general_government"),
    ("collincountytx", "TX", "county", "general_government"),
    ("fortbendcountytx", "TX", "county", "general_government"),
    ("williamsoncounty", "TX", "county", "general_government"),
    ("capmetro", "TX", "special_district", "transit"),
    ("viainfo", "TX", "special_district", "transit"),
    ("ridemetro", "TX", "special_district", "transit"),
    ("lcra", "TX", "special_district", "water_sewer"),
    ("saws", "TX", "special_district", "water_sewer"),
    ("miamidade", "FL", "county", "general_government"),
    ("broward", "FL", "county", "general_government"),
    ("palmbeach", "FL", "county", "general_government"),
    ("hillsboroughcounty", "FL", "county", "general_government"),
    ("orangecountyfl", "FL", "county", "general_government"),
    ("pinellas", "FL", "county", "general_government"),
    ("duval", "FL", "county", "general_government"),
    ("leegov", "FL", "county", "general_government"),
    ("polk-county", "FL", "county", "general_government"),
    ("brevardfl", "FL", "county", "general_government"),
    ("tampagov", "FL", "municipal", "general_government"),
    ("orlando", "FL", "municipal", "general_government"),
    ("coj", "FL", "municipal", "general_government"),
    ("sfwmd", "FL", "special_district", "flood_conservation"),
    ("jea", "FL", "special_district", "water_sewer"),
    ("goaa", "FL", "special_district", "airport"),
    ("tampaairport", "FL", "special_district", "airport"),
    ("jaxport", "FL", "special_district", "port"),
    ("porteverglades", "FL", "special_district", "port"),
    ("atlantaga", "GA", "municipal", "general_government"),
    ("fultoncountyga", "GA", "county", "general_government"),
    ("gwinnettcounty", "GA", "county", "general_government"),
    ("cobbcounty", "GA", "county", "general_government"),
    ("dekalbcountyga", "GA", "county", "general_government"),
    ("marta", "GA", "special_district", "transit"),
    ("gaports", "GA", "special_district", "port"),
    ("charlottenc", "NC", "municipal", "general_government"),
    ("raleighnc", "NC", "municipal", "general_government"),
    ("mecknc", "NC", "county", "general_government"),
    ("wakegov", "NC", "county", "general_government"),
    ("durhamnc", "NC", "municipal", "general_government"),
    ("fairfaxcounty", "VA", "county", "general_government"),
    ("loudoun", "VA", "county", "general_government"),
    ("pwcgov", "VA", "county", "general_government"),
    ("arlingtonva", "VA", "county", "general_government"),
    ("richmondgov", "VA", "municipal", "general_government"),
    ("vbgov", "VA", "municipal", "general_government"),
    ("norfolk", "VA", "municipal", "general_government"),
    ("hrsd", "VA", "special_district", "water_sewer"),
    ("mwaa", "VA", "special_district", "airport"),
    ("wmata", "DC", "special_district", "transit"),
    ("dcwater", "DC", "special_district", "water_sewer"),
    ("baltimorecity", "MD", "municipal", "general_government"),
    ("annearundel", "MD", "county", "general_government"),
    ("howardcountymd", "MD", "county", "general_government"),
    ("wsscwater", "MD", "special_district", "water_sewer"),
    ("septa", "PA", "special_district", "transit"),
    ("phila", "PA", "municipal", "general_government"),
    ("buckscounty", "PA", "county", "general_government"),
    ("montcopa", "PA", "county", "general_government"),
    ("chesco", "PA", "county", "general_government"),
    ("njtransit", "NJ", "special_district", "transit"),
    ("panynj", "NY", "special_district", "port"),
    ("mta", "NY", "special_district", "transit"),
    ("erie", "NY", "county", "general_government"),
    ("monroecounty", "NY", "county", "general_government"),
    ("suffolkcountyny", "NY", "county", "general_government"),
    ("nassaucountyny", "NY", "county", "general_government"),
    ("westchestergov", "NY", "county", "general_government"),
    ("mbta", "MA", "special_district", "transit"),
    ("mwra", "MA", "special_district", "water_sewer"),
    ("massport", "MA", "special_district", "airport"),
    ("boston", "MA", "municipal", "general_government"),
    ("cookcountyil", "IL", "county", "general_government"),
    ("dupagecounty", "IL", "county", "general_government"),
    ("lakecountyil", "IL", "county", "general_government"),
    ("willcounty", "IL", "county", "general_government"),
    ("transitchicago", "IL", "special_district", "transit"),
    ("cta", "IL", "special_district", "transit"),
    ("metrarail", "IL", "special_district", "transit"),
    ("mwrd", "IL", "special_district", "water_sewer"),
    ("columbus", "OH", "municipal", "general_government"),
    ("franklincountyohio", "OH", "county", "general_government"),
    ("cuyahogacounty", "OH", "county", "general_government"),
    ("hamiltoncountyohio", "OH", "county", "general_government"),
    ("neorsd", "OH", "special_district", "water_sewer"),
    ("cincinnati-oh", "OH", "municipal", "general_government"),
    ("clevelandohio", "OH", "municipal", "general_government"),
    ("detroitmi", "MI", "municipal", "general_government"),
    ("waynecounty", "MI", "county", "general_government"),
    ("oakgov", "MI", "county", "general_government"),
    ("glwater", "MI", "special_district", "water_sewer"),
    ("indy", "IN", "municipal", "general_government"),
    ("hennepin", "MN", "county", "general_government"),
    ("ramseycounty", "MN", "county", "general_government"),
    ("metrocouncil", "MN", "special_district", "transit"),
    ("milwaukee", "WI", "municipal", "general_government"),
    ("mmsd", "WI", "special_district", "water_sewer"),
    ("kcmo", "MO", "municipal", "general_government"),
    ("stlouis-mo", "MO", "municipal", "general_government"),
    ("nashville", "TN", "municipal", "general_government"),
    ("memphistn", "TN", "municipal", "general_government"),
    ("louisvilleky", "KY", "municipal", "general_government"),
    ("denvergov", "CO", "municipal", "general_government"),
    ("denverwater", "CO", "special_district", "water_sewer"),
    ("rtd-denver", "CO", "special_district", "transit"),
    ("coloradosprings", "CO", "municipal", "general_government"),
    ("auroragov", "CO", "municipal", "general_government"),
    ("jeffco", "CO", "county", "general_government"),
    ("arapahoegov", "CO", "county", "general_government"),
    ("adamscounty", "CO", "county", "general_government"),
    ("maricopa", "AZ", "county", "general_government"),
    ("phoenix", "AZ", "municipal", "general_government"),
    ("tucsonaz", "AZ", "municipal", "general_government"),
    ("mesaaz", "AZ", "municipal", "general_government"),
    ("scottsdaleaz", "AZ", "municipal", "general_government"),
    ("chandleraz", "AZ", "municipal", "general_government"),
    ("tempe", "AZ", "municipal", "general_government"),
    ("valleymetro", "AZ", "special_district", "transit"),
    ("srpnet", "AZ", "special_district", "water_sewer"),
    ("clarkcountynv", "NV", "county", "general_government"),
    ("lasvegasnevada", "NV", "municipal", "general_government"),
    ("lvvwd", "NV", "special_district", "water_sewer"),
    ("cabq", "NM", "municipal", "general_government"),
    ("slco", "UT", "county", "general_government"),
    ("slcgov", "UT", "municipal", "general_government"),
    ("rideuta", "UT", "special_district", "transit"),
    ("kingcounty", "WA", "county", "general_government"),
    ("seattle", "WA", "municipal", "general_government"),
    ("soundtransit", "WA", "special_district", "transit"),
    ("portseattle", "WA", "special_district", "port"),
    ("piercecountywa", "WA", "county", "general_government"),
    ("snohomishcountywa", "WA", "county", "general_government"),
    ("tacoma", "WA", "municipal", "general_government"),
    ("spokanecity", "WA", "municipal", "general_government"),
    ("portlandoregon", "OR", "municipal", "general_government"),
    ("multco", "OR", "county", "general_government"),
    ("trimet", "OR", "special_district", "transit"),
    ("portofportland", "OR", "special_district", "port"),
    ("ebmud", "CA", "special_district", "water_sewer"),
    ("sfpuc", "CA", "special_district", "water_sewer"),
    ("bart", "CA", "special_district", "transit"),
    ("metro", "CA", "special_district", "transit"),
    ("octa", "CA", "special_district", "transit"),
    ("sandag", "CA", "special_district", "transit"),
    ("vta", "CA", "special_district", "transit"),
    ("sacrt", "CA", "special_district", "transit"),
    ("mwdh2o", "CA", "special_district", "water_sewer"),
    ("sdcwa", "CA", "special_district", "water_sewer"),
    ("valleywater", "CA", "special_district", "water_sewer"),
    ("ocwd", "CA", "special_district", "water_sewer"),
    ("ocsan", "CA", "special_district", "water_sewer"),
    ("lacsd", "CA", "special_district", "water_sewer"),
    ("portoflosangeles", "CA", "special_district", "port"),
    ("polb", "CA", "special_district", "port"),
    ("portofoakland", "CA", "special_district", "port"),
    ("portofsandiego", "CA", "special_district", "port"),
)

# Curated anchor Socrata open-data views across major metros, counties, and states (verified HTTP 200)
CURATED_SOCRATA_SPECS: tuple[tuple[str, str, str, str, str, str, str | None], ...] = (
    # (tag, domain, view_id, agency_name, jurisdiction_level, authority_type, state)
    ("nyc_city_record", "data.cityofnewyork.us", "dg92-zbpx", "City of New York (City Record Online)", "municipal", "general_government", "NY"),
    ("nyc_mwbe_upcoming", "data.cityofnewyork.us", "ww83-bcks", "City of New York (Upcoming Procurements)", "municipal", "general_government", "NY"),
    ("la_ramp_open", "data.lacity.org", "hf3r-utnq", "City of Los Angeles (RAMP Open Bids)", "municipal", "general_government", "CA"),
    ("chicago_contracts", "data.cityofchicago.org", "rsxa-ify5", "City of Chicago Department of Procurement Services", "municipal", "general_government", "IL"),
    ("cook_county_bidtabs", "datacatalog.cookcountyil.gov", "32au-zaqn", "Cook County Office of the Chief Procurement Officer (Bid Tabs)", "county", "general_government", "IL"),
    ("cook_county_intent", "datacatalog.cookcountyil.gov", "bgq7-v7ms", "Cook County Office of the Chief Procurement Officer (Intent to Award)", "county", "general_government", "IL"),
    ("cook_county_plan", "datacatalog.cookcountyil.gov", "ce4m-t955", "Cook County Procurement Buying Plan", "county", "general_government", "IL"),
    ("montgomery_md_sol", "data.montgomerycountymd.gov", "eeq6-nnwe", "Montgomery County Office of Procurement", "county", "general_government", "MD"),
    ("delaware_open_bids", "data.delaware.gov", "2hnj-zwix", "State of Delaware Government Support Services (Open Bids)", "state_agency", "general_government", "DE"),
    ("delaware_closed_bids", "data.delaware.gov", "yhim-4378", "State of Delaware Government Support Services (Recently Closed Bids)", "state_agency", "general_government", "DE"),
    ("baton_rouge_upcoming", "data.brla.gov", "e5pk-us93", "City of Baton Rouge / Parish of East Baton Rouge (Upcoming)", "municipal", "general_government", "LA"),
    ("baton_rouge_openings", "data.brla.gov", "u9zk-8nix", "City of Baton Rouge / Parish of East Baton Rouge (Bid Openings)", "municipal", "general_government", "LA"),
    ("mesa_az_sol", "citydata.mesaaz.gov", "dfcn-ivuc", "City of Mesa Purchasing Division", "municipal", "general_government", "AZ"),
    ("illinois_edp_future", "illinois-edp.data.socrata.com", "6rb8-ntpm", "State of Illinois Capital & Future Solicitations", "state_agency", "general_government", "IL"),
    ("cambridge_ma_const", "data.cambridgema.gov", "pmii-ykdf", "City of Cambridge Purchasing (Construction Bids)", "municipal", "general_government", "MA"),
    ("cambridge_ma_all", "data.cambridgema.gov", "iud6-avxc", "City of Cambridge Purchasing (All Bids)", "municipal", "general_government", "MA"),
    ("ny_local_authorities", "data.ny.gov", "8w5p-k45m", "New York State Local Public Authorities Procurement", "special_district", "other", "NY"),
)

# Phase 1 State Roll-Up Procurement Portals
PHASE1_STATE_ROLLUP_SPECS: tuple[SourceSpec, ...] = (
    SourceSpec(
        source_uid="state:ga_gpr",
        adapter_family="state_rollup",
        tenant_slug="ga_gpr",
        agency_name="Georgia Procurement Registry (State & Local Mandate)",
        normalized_agency_name=py_name_norm("Georgia Procurement Registry"),
        jurisdiction_level="state_agency",
        authority_type="general_government",
        state="GA",
        county_fips=None,
        city="Atlanta",
        portal_url="https://ssl.doas.state.ga.us/gpr/index",
    ),
    SourceSpec(
        source_uid="state:va_eva",
        adapter_family="state_rollup",
        tenant_slug="va_eva",
        agency_name="Virginia eVA Statewide & Local Procurement Portal",
        normalized_agency_name=py_name_norm("Virginia eVA Statewide Procurement Portal"),
        jurisdiction_level="state_agency",
        authority_type="general_government",
        state="VA",
        county_fips=None,
        city="Richmond",
        portal_url="https://mvendor.cgieva.com/Vendor/public/AllOpportunities.jsp",
    ),
    SourceSpec(
        source_uid="state:ut_bonfire",
        adapter_family="state_rollup",
        tenant_slug="utah",
        agency_name="State of Utah Division of Purchasing (U3P Bonfire)",
        normalized_agency_name=py_name_norm("State of Utah Division of Purchasing"),
        jurisdiction_level="state_agency",
        authority_type="general_government",
        state="UT",
        county_fips=None,
        city="Salt Lake City",
        portal_url="https://utah.bonfirehub.com/portal/?tab=openOpportunities",
    ),
    SourceSpec(
        source_uid="state:sc_scbo",
        adapter_family="state_rollup",
        tenant_slug="sc_scbo",
        agency_name="South Carolina Business Opportunities (SCBO)",
        normalized_agency_name=py_name_norm("South Carolina Business Opportunities"),
        jurisdiction_level="state_agency",
        authority_type="general_government",
        state="SC",
        county_fips=None,
        city="Columbia",
        portal_url="https://scbo.sc.gov/online-edition",
    ),
    SourceSpec(
        source_uid="state:tx_esbd",
        adapter_family="state_rollup",
        tenant_slug="tx_esbd",
        agency_name="Texas Comptroller Electronic State Business Daily (ESBD)",
        normalized_agency_name=py_name_norm("Texas Comptroller Electronic State Business Daily"),
        jurisdiction_level="state_agency",
        authority_type="general_government",
        state="TX",
        county_fips=None,
        city="Austin",
        portal_url="https://www.txsmartbuy.gov/esbd",
    ),
    SourceSpec(
        source_uid="state:ca_caleprocure",
        adapter_family="state_rollup",
        tenant_slug="ca_caleprocure",
        agency_name="California Department of General Services (Cal eProcure)",
        normalized_agency_name=py_name_norm("California Department of General Services Cal eProcure"),
        jurisdiction_level="state_agency",
        authority_type="general_government",
        state="CA",
        county_fips=None,
        city="Sacramento",
        portal_url="https://caleprocure.ca.gov/pages/Events-BS3/event-search.aspx",
    ),
)

# Phase 1 State DOT Letting Sources (11 live active DOTs + NYSDOT WAF-tracked record)
PHASE1_STATE_DOT_SPECS: tuple[SourceSpec, ...] = (
    SourceSpec(
        source_uid="dot:txdot",
        adapter_family="state_dot",
        tenant_slug="txdot",
        agency_name="Texas Department of Transportation (TxDOT)",
        normalized_agency_name=py_name_norm("Texas Department of Transportation"),
        jurisdiction_level="state_dot",
        authority_type="highway_dot",
        state="TX",
        county_fips=None,
        city="Austin",
        portal_url="https://www.txdot.gov/business/letting-bids.html",
    ),
    SourceSpec(
        source_uid="dot:caltrans",
        adapter_family="state_dot",
        tenant_slug="caltrans",
        agency_name="California Department of Transportation (Caltrans)",
        normalized_agency_name=py_name_norm("California Department of Transportation"),
        jurisdiction_level="state_dot",
        authority_type="highway_dot",
        state="CA",
        county_fips=None,
        city="Sacramento",
        portal_url="https://ppmoe.dot.ca.gov/des/oe/weekly-ads/all-advertised.php",
    ),
    SourceSpec(
        source_uid="dot:fdot",
        adapter_family="state_dot",
        tenant_slug="fdot",
        agency_name="Florida Department of Transportation (FDOT)",
        normalized_agency_name=py_name_norm("Florida Department of Transportation"),
        jurisdiction_level="state_dot",
        authority_type="highway_dot",
        state="FL",
        county_fips=None,
        city="Tallahassee",
        portal_url="https://bidletting.fdot.gov/LettingMain",
    ),
    SourceSpec(
        source_uid="dot:odot_oh",
        adapter_family="state_dot",
        tenant_slug="odot_oh",
        agency_name="Ohio Department of Transportation (ODOT)",
        normalized_agency_name=py_name_norm("Ohio Department of Transportation"),
        jurisdiction_level="state_dot",
        authority_type="highway_dot",
        state="OH",
        county_fips=None,
        city="Columbus",
        portal_url="https://tims.dot.state.oh.us/ags/rest/services/Projects",
    ),
    SourceSpec(
        source_uid="dot:idot",
        adapter_family="state_dot",
        tenant_slug="idot",
        agency_name="Illinois Department of Transportation (IDOT)",
        normalized_agency_name=py_name_norm("Illinois Department of Transportation"),
        jurisdiction_level="state_dot",
        authority_type="highway_dot",
        state="IL",
        county_fips=None,
        city="Springfield",
        portal_url="https://gis1.dot.illinois.gov/arcgis/rest/services/GAI/ANN/MapServer/2",
    ),
    SourceSpec(
        source_uid="dot:vdot",
        adapter_family="state_dot",
        tenant_slug="vdot",
        agency_name="Virginia Department of Transportation (VDOT)",
        normalized_agency_name=py_name_norm("Virginia Department of Transportation"),
        jurisdiction_level="state_dot",
        authority_type="highway_dot",
        state="VA",
        county_fips=None,
        city="Richmond",
        portal_url="https://cabb.virginiadot.org/",
    ),
    SourceSpec(
        source_uid="dot:wsdot",
        adapter_family="state_dot",
        tenant_slug="wsdot",
        agency_name="Washington State Department of Transportation (WSDOT)",
        normalized_agency_name=py_name_norm("Washington State Department of Transportation"),
        jurisdiction_level="state_dot",
        authority_type="highway_dot",
        state="WA",
        county_fips=None,
        city="Olympia",
        portal_url="https://wsdot.wa.gov/business-wsdot/contracts/search-contracting-opportunities",
    ),
    SourceSpec(
        source_uid="dot:ncdot",
        adapter_family="state_dot",
        tenant_slug="ncdot",
        agency_name="North Carolina Department of Transportation (NCDOT)",
        normalized_agency_name=py_name_norm("North Carolina Department of Transportation"),
        jurisdiction_level="state_dot",
        authority_type="highway_dot",
        state="NC",
        county_fips=None,
        city="Raleigh",
        portal_url="https://connect.ncdot.gov/letting/Pages/Letting-List.aspx?let_type=Central&let_status=Advertised",
    ),
    SourceSpec(
        source_uid="dot:mdot_mi",
        adapter_family="state_dot",
        tenant_slug="mdot_mi",
        agency_name="Michigan Department of Transportation (MDOT)",
        normalized_agency_name=py_name_norm("Michigan Department of Transportation"),
        jurisdiction_level="state_dot",
        authority_type="highway_dot",
        state="MI",
        county_fips=None,
        city="Lansing",
        portal_url="https://mdotjboss.state.mi.us/BidLetting/BidLettingHome.htm",
    ),
    SourceSpec(
        source_uid="dot:gdot",
        adapter_family="state_dot",
        tenant_slug="gdot",
        agency_name="Georgia Department of Transportation (GDOT)",
        normalized_agency_name=py_name_norm("Georgia Department of Transportation"),
        jurisdiction_level="state_dot",
        authority_type="highway_dot",
        state="GA",
        county_fips=None,
        city="Atlanta",
        portal_url="https://ssl.doas.state.ga.us/gpr/index",
    ),
    SourceSpec(
        source_uid="dot:okdot",
        adapter_family="state_dot",
        tenant_slug="okdot",
        agency_name="Oklahoma Department of Transportation (ODOT)",
        normalized_agency_name=py_name_norm("Oklahoma Department of Transportation"),
        jurisdiction_level="state_dot",
        authority_type="highway_dot",
        state="OK",
        county_fips=None,
        city="Oklahoma City",
        portal_url="https://services6.arcgis.com/RBtoEUQ2lmN0K3GY/arcgis/rest/services/ODOT_Workplan_Roads_2020to2027_NoOffset/FeatureServer/0",
    ),
    SourceSpec(
        source_uid="dot:nysdot",
        adapter_family="state_dot",
        tenant_slug="nysdot",
        agency_name="New York State Department of Transportation (NYSDOT)",
        normalized_agency_name=py_name_norm("New York State Department of Transportation"),
        jurisdiction_level="state_dot",
        authority_type="highway_dot",
        state="NY",
        county_fips=None,
        city="Albany",
        portal_url="https://www.dot.ny.gov/doing-business/opportunities/const-notices",
    ),
)


def _is_valid_bonfire_slug(slug: str) -> bool:
    s = slug.strip().lower()
    if not re.match(r"^[a-z0-9][a-z0-9-]{1,48}$", s):
        return False
    if any(s == p or s.startswith(p + "-") or s.endswith("-" + p) for p in _BONFIRE_SKIP_PREFIXES):
        return False
    if any(tok in s for tok in ("staging", "e2e", "sandbox", "internal", "preprod", "dev-", "-dev", "-qa", "-test")):
        return False
    return True


def _infer_authority_from_slug(slug: str) -> tuple[str, str]:
    sl = slug.lower()
    if any(k in sl for k in ("transit", "metro", "rail", "dart", "bart", "marta", "septa", "wmata", "mbta", "rtd", "uta", "octa", "vta", "cta")):
        return "special_district", "transit"
    if any(k in sl for k in ("water", "sewer", "utility", "utilities", "mud", "mwrd", "mwra", "acwd", "ebmud", "sfpuc", "wssc", "hrsd", "saws", "neorsd")):
        return "special_district", "water_sewer"
    if any(k in sl for k in ("airport", "aviation", "dfw", "mwaa", "goaa", "massport", "lawa")):
        return "special_district", "airport"
    if any(k in sl for k in ("port", "seaport", "harbor", "polb", "panynj", "jaxport")):
        return "special_district", "port"
    if "county" in sl or sl.endswith(("co", "gov")) and any(c in sl for c in ("maricopa", "broward", "hennepin", "oakgov", "slco", "multco", "jeffco", "mecknc", "wakegov")):
        return "county", "general_government"
    if any(k in sl for k in ("isd", "usd", "school", "university", "college", "edu")):
        return "education", "university_school"
    return "municipal", "general_government"


def discover_bonfire_portals(*, verify_live: bool = True, max_verify: int = 220) -> list[SourceSpec]:
    """Discover *.bonfirehub.com agency subdomains via CertSpotter, HackerTarget, urlscan, and curated candidates."""
    hdr = {"User-Agent": BROWSER_UA, "Accept": "application/json, text/plain, */*"}
    slug_meta: dict[str, tuple[str | None, str, str]] = {}

    for slug, st, jlevel, atype in CANDIDATE_BONFIRE_SLUGS:
        if _is_valid_bonfire_slug(slug):
            slug_meta[slug.lower()] = (st, jlevel, atype)

    # 1. CertSpotter public CT issuance feed
    try:
        r = requests.get(
            "https://api.certspotter.com/v1/issuances",
            params={"domain": "bonfirehub.com", "include_subdomains": "true", "expand": "dns_names"},
            headers=hdr,
            timeout=20,
        )
        if r.status_code == 200:
            for item in r.json():
                for dns in item.get("dns_names") or []:
                    d = dns.lower().lstrip("*.")
                    if d.endswith(".bonfirehub.com"):
                        sub = d[: -len(".bonfirehub.com")]
                        if "." not in sub and _is_valid_bonfire_slug(sub) and sub not in slug_meta:
                            jl, at = _infer_authority_from_slug(sub)
                            slug_meta[sub] = (None, jl, at)
    except Exception as exc:  # noqa: BLE001
        print(f"[discover:bonfire] certspotter skipped: {exc}", flush=True)

    # 2. HackerTarget passive DNS hostsearch
    try:
        r = requests.get("https://api.hackertarget.com/hostsearch/?q=bonfirehub.com", headers=hdr, timeout=20)
        if r.status_code == 200 and "API count exceeded" not in r.text:
            for line in r.text.splitlines():
                host = line.split(",")[0].strip().lower()
                if host.endswith(".bonfirehub.com"):
                    sub = host[: -len(".bonfirehub.com")]
                    if "." not in sub and _is_valid_bonfire_slug(sub) and sub not in slug_meta:
                        jl, at = _infer_authority_from_slug(sub)
                        slug_meta[sub] = (None, jl, at)
    except Exception as exc:  # noqa: BLE001
        print(f"[discover:bonfire] hackertarget skipped: {exc}", flush=True)

    # 3. urlscan.io public index
    try:
        r = requests.get(
            "https://urlscan.io/api/v1/search/",
            params={"q": "bonfirehub.com", "size": "500"},
            headers=hdr,
            timeout=20,
        )
        if r.status_code == 200:
            for it in r.json().get("results") or []:
                dom = (it.get("page", {}).get("domain") or "").lower()
                if dom.endswith(".bonfirehub.com"):
                    sub = dom[: -len(".bonfirehub.com")]
                    if "." not in sub and _is_valid_bonfire_slug(sub) and sub not in slug_meta:
                        jl, at = _infer_authority_from_slug(sub)
                        slug_meta[sub] = (None, jl, at)
    except Exception as exc:  # noqa: BLE001
        print(f"[discover:bonfire] urlscan skipped: {exc}", flush=True)

    specs: list[SourceSpec] = []
    sess = requests.Session()
    sess.headers.update({"User-Agent": BROWSER_UA, "Accept": "application/json"})

    # Check high-capex curated metro authorities, counties, and cities first, then CT/DNS slugs
    ordered_slugs = sorted(slug_meta.keys(), key=lambda k: (0 if slug_meta[k][0] is not None else 1, k))
    checked = 0
    consecutive_429 = 0
    for slug in ordered_slugs:
        if slug == "utah":
            # Tracked explicitly under PHASE1_STATE_ROLLUP_SPECS (state:ut_bonfire)
            continue
        st, jlevel, atype = slug_meta[slug]
        portal_url = f"https://{slug}.bonfirehub.com/portal/?tab=openOpportunities"
        if not verify_live or checked >= max_verify:
            continue
        if not dns_resolves(f"{slug}.bonfirehub.com"):
            continue

        checked += 1
        api_url = f"https://{slug}.bonfirehub.com/PublicPortal/getOpenPublicOpportunitiesSectionData"
        tenant_gov = RateGovernor(
            host=f"{slug}.bonfirehub.com",
            max_rate=0.5,
            warmup_rate=0.5,
            warmup_requests=5,
            breaker_sleep_s=1.0,
        )
        time.sleep(1.4)
        try:
            resp = governed_call(tenant_gov, lambda _u=api_url: sess.get(_u, timeout=(5, 12)))
        except ThrottleHalt:
            consecutive_429 += 1
            if consecutive_429 >= 3:
                print("[discover:bonfire] repeated 429/403 across tenants; stopping verification cleanly.", flush=True)
                break
            continue
        except requests.RequestException:
            continue

        if resp.status_code == 429:
            consecutive_429 += 1
            if consecutive_429 >= 2:
                break
            continue
        if resp.status_code != 200:
            continue
        consecutive_429 = 0
        ctype = (resp.headers.get("content-type") or "").lower()
        if "json" not in ctype and not resp.text.lstrip().startswith("{"):
            continue
        try:
            payload = resp.json()
        except ValueError:
            continue
        if payload.get("success") != 1:
            continue

        pretty_name = f"{slug.replace('-', ' ').title()} (Bonfire Portal)"
        specs.append(
            SourceSpec(
                source_uid=f"bonfire:{slug}",
                adapter_family="bonfire",
                tenant_slug=slug,
                agency_name=pretty_name,
                normalized_agency_name=py_name_norm(slug.replace("-", " ")),
                jurisdiction_level=jlevel,
                authority_type=atype,
                state=st,
                county_fips=None,
                city=None,
                portal_url=portal_url,
            )
        )

    print(f"[discover:bonfire] verified {len(specs)} live Bonfire agency portals (checked={checked})", flush=True)
    return specs


def discover_cdx_portals() -> list[SourceSpec]:
    """Enumerate PlanetBids portal IDs and OpenGov portal slugs via Wayback CDX index."""
    hdr = {"User-Agent": BROWSER_UA}
    specs: list[SourceSpec] = []

    # 1. PlanetBids numeric agency portal IDs
    try:
        r_pb = requests.get(
            "https://web.archive.org/cdx/search/cdx",
            params={
                "url": "pbsystem.planetbids.com/portal/*",
                "output": "json",
                "fl": "original",
                "collapse": "urlkey",
                "limit": "15000",
            },
            headers=hdr,
            timeout=30,
        )
        if r_pb.status_code == 200 and r_pb.text.strip().startswith("["):
            pids = sorted(
                {
                    m.group(1)
                    for row in r_pb.json()[1:]
                    if row and (m := re.search(r"/portal/(\d{4,7})(?:/|$)", row[0]))
                }
            )
            for pid in pids:
                specs.append(
                    SourceSpec(
                        source_uid=f"planetbids:{pid}",
                        adapter_family="planetbids",
                        tenant_slug=pid,
                        agency_name=f"PlanetBids Agency Portal {pid}",
                        normalized_agency_name=f"PLANETBIDS AGENCY PORTAL {pid}",
                        jurisdiction_level="municipal",
                        authority_type="general_government",
                        state=None,
                        county_fips=None,
                        city=None,
                        portal_url=f"https://pbsystem.planetbids.com/portal/{pid}/bo/bo-search",
                    )
                )
            print(f"[discover:planetbids] discovered {len(pids)} PlanetBids agency portals", flush=True)
    except Exception as exc:  # noqa: BLE001
        print(f"[discover:planetbids] CDX query failed: {exc}", flush=True)

    # 2. OpenGov Procurement agency portal slugs
    try:
        r_og = requests.get(
            "https://web.archive.org/cdx/search/cdx",
            params={
                "url": "procurement.opengov.com/portal/*",
                "output": "json",
                "fl": "original",
                "collapse": "urlkey",
                "limit": "20000",
            },
            headers=hdr,
            timeout=30,
        )
        if r_og.status_code == 200 and r_og.text.strip().startswith("["):
            raw_slugs = {
                m.group(1).lower()
                for row in r_og.json()[1:]
                if row and (m := re.search(r"procurement\.opengov\.com/portal/([a-zA-Z0-9_-]{3,45})(?:/|\?|$)", row[0]))
            }
            clean_slugs = sorted(
                s
                for s in raw_slugs
                if not s.endswith("-")
                and not s.startswith("-")
                and s not in ("portal", "signup", "login", "embed", "agencycode", "search", "projects")
            )
            for slug in clean_slugs:
                jl, at = _infer_authority_from_slug(slug)
                specs.append(
                    SourceSpec(
                        source_uid=f"opengov:{slug}",
                        adapter_family="opengov",
                        tenant_slug=slug,
                        agency_name=f"{slug.replace('-', ' ').title()} (OpenGov Portal)",
                        normalized_agency_name=py_name_norm(slug.replace("-", " ")),
                        jurisdiction_level=jl,
                        authority_type=at,
                        state=None,
                        county_fips=None,
                        city=None,
                        portal_url=f"https://procurement.opengov.com/portal/{slug}",
                    )
                )
            print(f"[discover:opengov] discovered {len(clean_slugs)} OpenGov agency portals", flush=True)
    except Exception as exc:  # noqa: BLE001
        print(f"[discover:opengov] CDX query failed: {exc}", flush=True)

    return specs


def discover_socrata_catalog_specs() -> list[SourceSpec]:
    """Combine curated high-volume Socrata views with dynamic Socrata Discovery API procurement datasets."""
    specs: dict[str, SourceSpec] = {}
    for tag, dom, vid, agency, jl, at, st in CURATED_SOCRATA_SPECS:
        uid = f"socrata:{dom}:{vid}"
        specs[uid] = SourceSpec(
            source_uid=uid,
            adapter_family="socrata",
            tenant_slug=f"{dom}:{vid}:{tag}",
            agency_name=agency,
            normalized_agency_name=py_name_norm(agency),
            jurisdiction_level=jl,
            authority_type=at,
            state=st,
            county_fips=None,
            city=None,
            portal_url=f"https://{dom}/d/{vid}",
        )

    hdr = {"User-Agent": BROWSER_UA}
    for q in ("open bids", "procurement solicitations", "bid tabulations", "rfp opportunities"):
        try:
            r = requests.get(
                "https://api.us.socrata.com/api/catalog/v1",
                params={"q": q, "only": "datasets", "limit": "40"},
                headers=hdr,
                timeout=20,
            )
            if r.status_code != 200:
                continue
            for item in r.json().get("results") or []:
                res = item.get("resource") or {}
                meta = item.get("metadata") or {}
                dom = (meta.get("domain") or "").lower()
                vid = res.get("id") or ""
                name = res.get("name") or ""
                upd = (res.get("updatedAt") or "")[:10]
                cols = [c.lower() for c in (res.get("columns_field_name") or [])]
                if not dom.endswith((".gov", ".us")) or not vid or upd < "2025-01-01":
                    continue
                if any(dom == "data.texas.gov" and vid in ("de7b-7dna", "qh8x-rm8r", "jrm5-pjax") for _ in (1,)):
                    # Handled directly by the TxDOT DOT adapter with pay-item & bid-tab joins
                    continue
                nl = name.lower()
                if any(bad in nl for bad in ("charit", "campaign", "lobby", "election", "broadband asset", "work zone")):
                    continue
                if not any(k in nl for k in ("bid", "solicit", "procure", "rfp")):
                    continue
                # Require at least one title/description column and one id/date column
                if not any( any(t in c for t in ("title", "desc", "name", "project", "solicitation")) for c in cols ):
                    continue
                uid = f"socrata:{dom}:{vid}"
                if uid not in specs:
                    agency = f"{dom} ({name[:70]})"
                    specs[uid] = SourceSpec(
                        source_uid=uid,
                        adapter_family="socrata",
                        tenant_slug=f"{dom}:{vid}:catalog",
                        agency_name=agency,
                        normalized_agency_name=py_name_norm(dom.split(".")[0]),
                        jurisdiction_level="municipal" if "city" in dom else "state_agency",
                        authority_type="general_government",
                        state=None,
                        county_fips=None,
                        city=None,
                        portal_url=f"https://{dom}/d/{vid}",
                    )
        except Exception as exc:  # noqa: BLE001
            print(f"[discover:socrata] query={q!r} skipped: {exc}", flush=True)

    print(f"[discover:socrata] total Socrata procurement views registered: {len(specs)}", flush=True)
    return list(specs.values())


def run_portal_discovery(
    *,
    verify_bonfire: bool = True,
    max_bonfire_verify: int = 220,
    max_civicplus_probe: int = 12_000,
) -> dict[str, Any]:
    """Execute full national Phase 1 + Phase 2 + Phase 3 portal discovery & seed ops.sled_sources."""
    from pipelines.sled_procurement.civicplus import discover_civicplus_portals
    from pipelines.sled_procurement.ledger import load_enabled_sources
    from pipelines.sled_procurement.phase2_catalog import (
        PHASE2_STATE_DOT_SPECS,
        PHASE2_STATE_ROLLUP_SPECS,
        discover_ionwave_portals,
        discover_publicpurchase_portals,
    )
    from pipelines.sled_procurement.phase4_erp_and_states import (
        PHASE4_JAGGAER_MULTI_TENANT_SPECS,
        PHASE4_STATE_ERP_SPECS,
    )
    from pipelines.sled_procurement.special_authorities import PHASE3_SPECIAL_AUTHORITY_SPECS

    existing_cp_domains = {
        s.tenant_slug.lower()
        for s in load_enabled_sources(("civicplus",))
        if s.tenant_slug
    }

    all_specs: dict[str, SourceSpec] = {}
    for s in PHASE1_STATE_DOT_SPECS:
        all_specs[s.source_uid] = s
    for s in PHASE2_STATE_DOT_SPECS:
        all_specs[s.source_uid] = s
    for s in PHASE1_STATE_ROLLUP_SPECS:
        all_specs[s.source_uid] = s
    for s in PHASE2_STATE_ROLLUP_SPECS:
        all_specs[s.source_uid] = s
    for s in PHASE4_STATE_ERP_SPECS:
        all_specs[s.source_uid] = s
    for s in PHASE3_SPECIAL_AUTHORITY_SPECS:
        all_specs[s.source_uid] = s
    for s in PHASE4_JAGGAER_MULTI_TENANT_SPECS:
        all_specs[s.source_uid] = s
    for s in discover_socrata_catalog_specs():
        all_specs[s.source_uid] = s
    for s in discover_bonfire_portals(verify_live=verify_bonfire, max_verify=max_bonfire_verify):
        all_specs[s.source_uid] = s
    for s in discover_ionwave_portals(max_verify=120):
        all_specs[s.source_uid] = s
    for s in discover_publicpurchase_portals():
        all_specs[s.source_uid] = s
    for s in discover_civicplus_portals(existing_domains=existing_cp_domains, max_probe=max_civicplus_probe):
        all_specs[s.source_uid] = s
    for s in discover_cdx_portals():
        all_specs[s.source_uid] = s

    spec_list = list(all_specs.values())
    upserted = upsert_sources(spec_list)
    by_family: dict[str, int] = {}
    for s in spec_list:
        by_family[s.adapter_family] = by_family.get(s.adapter_family, 0) + 1
    print(f"[discover] upserted {upserted} total sources into ops.sled_sources: {by_family}", flush=True)
    return {"total_sources": upserted, "by_family": by_family}
