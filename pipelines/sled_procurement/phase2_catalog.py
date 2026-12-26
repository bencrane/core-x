"""Phase 2 National Catalog & Multi-Tenant Discovery:
  - Remaining 39 State DOTs + DC (completing all 51 US DOT jurisdictions: 50 States + DC)
  - Next 11 State Roll-Up Procurement Portals (NY NYSCR, WA WEBS, MA COMMBUYS, NJ NJSTART,
    IL BidBuy, NV NevadaEPro, OR OregonBuys, MD eMMA, NC eVP, FL VIP, HI HANDS)
  - IonWave (`*.ionwave.net`) & PublicPurchase (`www.publicpurchase.com`) multi-tenant discovery
"""

from __future__ import annotations

import re

import requests

from pipelines._lib.rate_governor import BROWSER_UA, RateGovernor, ThrottleHalt
from pipelines.sled_procurement.http_client import dns_resolves, governed_call
from pipelines.sled_procurement.ledger import SourceSpec
from pipelines.sled_procurement.normalize import py_name_norm

# ---------------------------------------------------------------------------
# 1. Phase 2 State Roll-Up Portals (11 portals -> 17 total state roll-ups with Phase 1)
# ---------------------------------------------------------------------------
PHASE2_STATE_ROLLUP_SPECS: tuple[SourceSpec, ...] = (
    SourceSpec(
        source_uid="state:ny_nyscr",
        adapter_family="state_rollup",
        tenant_slug="ny_nyscr",
        agency_name="New York State Contract Reporter (NYSCR)",
        normalized_agency_name=py_name_norm("New York State Contract Reporter"),
        jurisdiction_level="state_agency",
        authority_type="general_government",
        state="NY",
        county_fips=None,
        city="Albany",
        portal_url="https://www.nyscr.ny.gov/Ads/Search",
    ),
    SourceSpec(
        source_uid="state:wa_webs",
        adapter_family="state_rollup",
        tenant_slug="wa_webs",
        agency_name="Washington Electronic Business Solution (WEBS)",
        normalized_agency_name=py_name_norm("Washington Electronic Business Solution WEBS"),
        jurisdiction_level="state_agency",
        authority_type="general_government",
        state="WA",
        county_fips=None,
        city="Olympia",
        portal_url="https://pr-webs-vendor.des.wa.gov/BidCalendar.aspx",
    ),
    SourceSpec(
        source_uid="state:ma_commbuys",
        adapter_family="state_rollup",
        tenant_slug="ma_commbuys",
        agency_name="Massachusetts COMMBUYS Statewide & Municipal Procurement",
        normalized_agency_name=py_name_norm("Massachusetts COMMBUYS"),
        jurisdiction_level="state_agency",
        authority_type="general_government",
        state="MA",
        county_fips=None,
        city="Boston",
        portal_url="https://www.commbuys.com/bso/view/search/external/advancedSearchBid.xhtml?openBids=true",
    ),
    SourceSpec(
        source_uid="state:nj_njstart",
        adapter_family="state_rollup",
        tenant_slug="nj_njstart",
        agency_name="New Jersey NJSTART eProcurement Portal",
        normalized_agency_name=py_name_norm("New Jersey NJSTART"),
        jurisdiction_level="state_agency",
        authority_type="general_government",
        state="NJ",
        county_fips=None,
        city="Trenton",
        portal_url="https://www.njstart.gov/bso/view/search/external/advancedSearchBid.xhtml?openBids=true",
    ),
    SourceSpec(
        source_uid="state:il_bidbuy",
        adapter_family="state_rollup",
        tenant_slug="il_bidbuy",
        agency_name="Illinois BidBuy Statewide eProcurement System",
        normalized_agency_name=py_name_norm("Illinois BidBuy"),
        jurisdiction_level="state_agency",
        authority_type="general_government",
        state="IL",
        county_fips=None,
        city="Springfield",
        portal_url="https://www.bidbuy.illinois.gov/bso/view/search/external/advancedSearchBid.xhtml?openBids=true",
    ),
    SourceSpec(
        source_uid="state:nv_nevp",
        adapter_family="state_rollup",
        tenant_slug="nv_nevp",
        agency_name="NevadaEPro Statewide Procurement Portal",
        normalized_agency_name=py_name_norm("NevadaEPro Statewide Procurement Portal"),
        jurisdiction_level="state_agency",
        authority_type="general_government",
        state="NV",
        county_fips=None,
        city="Carson City",
        portal_url="https://nevadaepro.com/bso/view/search/external/advancedSearchBid.xhtml?openBids=true",
    ),
    SourceSpec(
        source_uid="state:or_oregonbuys",
        adapter_family="state_rollup",
        tenant_slug="or_oregonbuys",
        agency_name="OregonBuys Statewide & Local eProcurement",
        normalized_agency_name=py_name_norm("OregonBuys Statewide eProcurement"),
        jurisdiction_level="state_agency",
        authority_type="general_government",
        state="OR",
        county_fips=None,
        city="Salem",
        portal_url="https://oregonbuys.gov/bso/view/search/external/advancedSearchBid.xhtml?openBids=true",
    ),
    SourceSpec(
        source_uid="state:md_emma",
        adapter_family="state_rollup",
        tenant_slug="md_emma",
        agency_name="eMaryland Marketplace Advantage (eMMA)",
        normalized_agency_name=py_name_norm("eMaryland Marketplace Advantage"),
        jurisdiction_level="state_agency",
        authority_type="general_government",
        state="MD",
        county_fips=None,
        city="Baltimore",
        portal_url="https://emma.maryland.gov/page.aspx/en/rfp/request_browse_public",
    ),
    SourceSpec(
        source_uid="state:nc_evp",
        adapter_family="state_rollup",
        tenant_slug="nc_evp",
        agency_name="North Carolina Electronic Vendor Portal (eVP)",
        normalized_agency_name=py_name_norm("North Carolina Electronic Vendor Portal"),
        jurisdiction_level="state_agency",
        authority_type="general_government",
        state="NC",
        county_fips=None,
        city="Raleigh",
        portal_url="https://evp.nc.gov/solicitations/",
    ),
    SourceSpec(
        source_uid="state:fl_vip",
        adapter_family="state_rollup",
        tenant_slug="fl_vip",
        agency_name="Florida Vendor Information Portal (MyFloridaMarketPlace VIP)",
        normalized_agency_name=py_name_norm("Florida Vendor Information Portal"),
        jurisdiction_level="state_agency",
        authority_type="general_government",
        state="FL",
        county_fips=None,
        city="Tallahassee",
        portal_url="https://vendor.myfloridamarketplace.com/search/bids",
    ),
    SourceSpec(
        source_uid="state:hi_hands",
        adapter_family="state_rollup",
        tenant_slug="hi_hands",
        agency_name="Hawaii Awards & Notices Data System (HANDS)",
        normalized_agency_name=py_name_norm("Hawaii Awards and Notices Data System HANDS"),
        jurisdiction_level="state_agency",
        authority_type="general_government",
        state="HI",
        county_fips=None,
        city="Honolulu",
        portal_url="https://hands.ehawaii.gov/hands/opportunities",
    ),
)

# ---------------------------------------------------------------------------
# 2. Remaining 39 State DOTs + DC (completing all 50 States + DC = 51 DOTs)
# ---------------------------------------------------------------------------
_PHASE2_DOT_DEFS: tuple[tuple[str, str, str, str, str], ...] = (
    # (slug, state, agency_name, city, portal_url)
    ("aldot", "AL", "Alabama Department of Transportation (ALDOT)", "Montgomery", "https://alletting.aldot.gov/"),
    ("akdot", "AK", "Alaska Department of Transportation and Public Facilities (DOT&PF)", "Juneau", "https://dot.alaska.gov/procurement/awp/"),
    ("adot", "AZ", "Arizona Department of Transportation (ADOT)", "Phoenix", "https://azdot.gov/business/contracts-and-specifications/current-advertisements"),
    ("ardot", "AR", "Arkansas Department of Transportation (ARDOT)", "Little Rock", "https://www.ardot.gov/divisions/program-management/construction-contract-development/"),
    ("cdot", "CO", "Colorado Department of Transportation (CDOT)", "Denver", "https://dtdapps.codot.gov/server/rest/services/ProLo/ProLo/MapServer/8"),
    ("ctdot", "CT", "Connecticut Department of Transportation (CTDOT)", "Newington", "https://services1.arcgis.com/FCaUeJ5SOVtImake/arcgis/rest/services/CTDOT_Project_Work_Areas/FeatureServer/0"),
    ("deldot", "DE", "Delaware Department of Transportation (DelDOT)", "Dover", "https://data.delaware.gov/d/2hnj-zwix"),
    ("ddot_dc", "DC", "District Department of Transportation (DDOT)", "Washington", "https://maps2.dcgis.dc.gov/dcgis/rest/services/DCGIS_DATA/Transportation_Plans_Projects_Study_WebMercator/MapServer/138"),
    ("hdot", "HI", "Hawaii Department of Transportation (HDOT)", "Honolulu", "https://hidot.hawaii.gov/administration/con/current-bid-openings/"),
    ("itd", "ID", "Idaho Transportation Department (ITD)", "Boise", "https://gisp.itd.idaho.gov/server/rest/services/GDWarehouse/RoadNetwork_Other/FeatureServer/0"),
    ("indot", "IN", "Indiana Department of Transportation (INDOT)", "Indianapolis", "https://www.in.gov/indot/doing-business-with-indot/home/contracts/"),
    ("iowadot", "IA", "Iowa Department of Transportation (IowaDOT)", "Ames", "https://services.arcgis.com/8lRhdTsQyJpO52F1/arcgis/rest/services/Project_Scheduling_Public_Bid_Line_View/FeatureServer/0"),
    ("kdot", "KS", "Kansas Department of Transportation (KDOT)", "Topeka", "https://services6.arcgis.com/eNPJk90aMrXNOKF8/arcgis/rest/services/Centroids_for_KDOT_Projects___IKE/FeatureServer/0"),
    ("kytc", "KY", "Kentucky Transportation Cabinet (KYTC)", "Frankfort", "https://services2.arcgis.com/CcI36Pduqd0OR4W9/arcgis/rest/services/SHIFT_2026_Local_Projects/FeatureServer/0"),
    ("ladotd", "LA", "Louisiana Department of Transportation and Development (LaDOTD)", "Baton Rouge", "https://wwwapps.dotd.la.gov/engineering/lettings/"),
    ("mainedot", "ME", "Maine Department of Transportation (MaineDOT)", "Augusta", "https://services1.arcgis.com/RbMX0mRVOFNTdLzd/arcgis/rest/services/Construction_Advertise_Schedule_-_Line/FeatureServer/0"),
    ("mdot_sha", "MD", "Maryland State Highway Administration (MDOT SHA)", "Baltimore", "https://services.arcgis.com/njFNhDsUCentVYJW/arcgis/rest/services/MDOT_SHA_Projects_(Construction)/FeatureServer/0"),
    ("massdot", "MA", "Massachusetts Department of Transportation (MassDOT)", "Boston", "https://www.commbuys.com/bso/view/search/external/advancedSearchBid.xhtml?openBids=true"),
    ("mndot", "MN", "Minnesota Department of Transportation (MnDOT)", "Saint Paul", "https://services.arcgis.com/qWbGMYB49y8mLbRt/arcgis/rest/services/2026_2035_Capital_Highway_Investment_Plan_Feature_Layers_view/FeatureServer/0"),
    ("msdot", "MS", "Mississippi Department of Transportation (MDOT)", "Jackson", "https://mdot.ms.gov/bidsystem_data/"),
    ("modot", "MO", "Missouri Department of Transportation (MoDOT)", "Jefferson City", "https://services.arcgis.com/rD2ylXRs80UroD90/arcgis/rest/services/NRC_PT_MoDOT_Projects/FeatureServer/0"),
    ("mdt_mt", "MT", "Montana Department of Transportation (MDT)", "Helena", "https://gis.mtmdt.us/server/rest/services/MDTGIS/Tentative_Construction_Plan/MapServer/1"),
    ("nedot", "NE", "Nebraska Department of Transportation (NDOT)", "Lincoln", "https://gis.ne.gov/dot/rest/services/ProgramBookDOT/FeatureServer/0"),
    ("nvdot", "NV", "Nevada Department of Transportation (NDOT)", "Carson City", "https://services9.arcgis.com/eNX73FDxjlKFtCtH/arcgis/rest/services/NDOT_Project_Lines/FeatureServer/0"),
    ("nhdot", "NH", "New Hampshire Department of Transportation (NHDOT)", "Concord", "https://services1.arcgis.com/Lxx6ZzbB9K8v0kCg/arcgis/rest/services/Ten_Year_Plan_Locations_2025_2034/FeatureServer/0"),
    ("njdot", "NJ", "New Jersey Department of Transportation (NJDOT)", "Trenton", "https://www.njstart.gov/bso/view/search/external/advancedSearchBid.xhtml?openBids=true"),
    ("nmdot", "NM", "New Mexico Department of Transportation (NMDOT)", "Santa Fe", "https://services.arcgis.com/hOpd7wfnKm16p9D9/arcgis/rest/services/NMDOT_ESTIP_Project_Locations/FeatureServer/0"),
    ("nddot", "ND", "North Dakota Department of Transportation (NDDOT)", "Bismarck", "https://gis.dot.nd.gov/arcgis/rest/services/external/Construction_Spec_and_Code/FeatureServer/0"),
    ("ordot", "OR", "Oregon Department of Transportation (ODOT)", "Salem", "https://oregonbuys.gov/bso/view/search/external/advancedSearchBid.xhtml?openBids=true"),
    ("penndot", "PA", "Pennsylvania Department of Transportation (PennDOT)", "Harrisburg", "https://gis.penndot.pa.gov/gis/rest/services/opendata/transportationprojectslines/MapServer/0"),
    ("ridot", "RI", "Rhode Island Department of Transportation (RIDOT)", "Providence", "https://services1.arcgis.com/9lDFdeC4JIBgML6L/arcgis/rest/services/RIDOT_Statewide_Safety_Project_Locations/FeatureServer/0"),
    ("scdot", "SC", "South Carolina Department of Transportation (SCDOT)", "Columbia", "https://scbo.sc.gov/online-edition"),
    ("sddot", "SD", "South Dakota Department of Transportation (SDDOT)", "Pierre", "https://dot.sd.gov/doing-business/contractors/bid-letting-information/"),
    ("tdot", "TN", "Tennessee Department of Transportation (TDOT)", "Nashville", "https://services2.arcgis.com/nf3p7v7Zy4fTOh6M/arcgis/rest/services/Construction/FeatureServer/0"),
    ("udot", "UT", "Utah Department of Transportation (UDOT)", "Salt Lake City", "https://services.arcgis.com/pA2nEVnB6tquxgOW/arcgis/rest/services/Projects_as_Lines/FeatureServer/0"),
    ("vtrans", "VT", "Vermont Agency of Transportation (VTrans)", "Montpelier", "https://services1.arcgis.com/NXmBVyW5TaiCXqFs/arcgis/rest/services/Structures_FLV_External/FeatureServer/0"),
    ("wvdot", "WV", "West Virginia Department of Transportation (WVDOT)", "Charleston", "https://services2.arcgis.com/xLpB90lOmCXYDAWo/arcgis/rest/services/WVDOT_Title_VI_HUB_Active_Projects/FeatureServer/0"),
    ("wisdot", "WI", "Wisconsin Department of Transportation (WisDOT)", "Madison", "https://dotmaps.wi.gov/arcgis/rest/services/agohub/HIGHWAY_PROGRAM_2_4_6_YEAR/MapServer/0"),
    ("wydot", "WY", "Wyoming Department of Transportation (WYDOT)", "Cheyenne", "https://services.arcgis.com/04HiymDgLlsbhaV4/arcgis/rest/services/WYDOT_STIP_AGOL/FeatureServer/0"),
)

PHASE2_STATE_DOT_SPECS: tuple[SourceSpec, ...] = tuple(
    SourceSpec(
        source_uid=f"dot:{slug}",
        adapter_family="state_dot",
        tenant_slug=slug,
        agency_name=agency,
        normalized_agency_name=py_name_norm(agency.split("(")[0].strip()),
        jurisdiction_level="state_dot",
        authority_type="highway_dot",
        state=st,
        county_fips=None,
        city=city,
        portal_url=url,
    )
    for slug, st, agency, city, url in _PHASE2_DOT_DEFS
)

# ---------------------------------------------------------------------------
# 3. IonWave (`*.ionwave.net`) Multi-Tenant Discovery
# ---------------------------------------------------------------------------
CANDIDATE_IONWAVE_SLUGS: tuple[tuple[str, str | None, str, str], ...] = (
    ("sawsbid", "TX", "special_district", "water_sewer"),
    ("allentx", "TX", "municipal", "general_government"),
    ("abileneisd", "TX", "education", "university_school"),
    ("aisd", "TX", "education", "university_school"),
    ("aledoisd", "TX", "education", "university_school"),
    ("aliefisd", "TX", "education", "university_school"),
    ("allenisd", "TX", "education", "university_school"),
    ("791coop", "TX", "special_district", "other"),
    ("259ebid", "KS", "education", "university_school"),
    ("cpsenergy", "TX", "special_district", "water_sewer"),
    ("lubbock", "TX", "municipal", "general_government"),
    ("waco", "TX", "municipal", "general_government"),
    ("denton", "TX", "municipal", "general_government"),
    ("garland", "TX", "municipal", "general_government"),
    ("irving", "TX", "municipal", "general_government"),
    ("mesquite", "TX", "municipal", "general_government"),
    ("carrollton", "TX", "municipal", "general_government"),
    ("richardson", "TX", "municipal", "general_government"),
    ("lewisville", "TX", "municipal", "general_government"),
    ("roundrock", "TX", "municipal", "general_government"),
    ("georgetown", "TX", "municipal", "general_government"),
    ("newbraunfels", "TX", "municipal", "general_government"),
    ("sanmarcos", "TX", "municipal", "general_government"),
    ("sugarland", "TX", "municipal", "general_government"),
    ("pearland", "TX", "municipal", "general_government"),
    ("leaguecity", "TX", "municipal", "general_government"),
    ("galveston", "TX", "municipal", "general_government"),
    ("beaumont", "TX", "municipal", "general_government"),
    ("tyler", "TX", "municipal", "general_government"),
    ("midland", "TX", "municipal", "general_government"),
    ("odessa", "TX", "municipal", "general_government"),
    ("laredo", "TX", "municipal", "general_government"),
    ("mcallen", "TX", "municipal", "general_government"),
    ("brownsville", "TX", "municipal", "general_government"),
    ("dallasisd", "TX", "education", "university_school"),
    ("houstonisd", "TX", "education", "university_school"),
    ("fortworthisd", "TX", "education", "university_school"),
    ("nisd", "TX", "education", "university_school"),
    ("neisd", "TX", "education", "university_school"),
    ("cfisd", "TX", "education", "university_school"),
    ("katyisd", "TX", "education", "university_school"),
    ("fbisd", "TX", "education", "university_school"),
    ("conroeisd", "TX", "education", "university_school"),
    ("friscoisd", "TX", "education", "university_school"),
    ("planoisd", "TX", "education", "university_school"),
    ("leanderisd", "TX", "education", "university_school"),
    ("killeenisd", "TX", "education", "university_school"),
    ("pasadenaisd", "TX", "education", "university_school"),
    ("garlandisd", "TX", "education", "university_school"),
    ("arl", "TX", "municipal", "general_government"),
    ("omaha", "NE", "municipal", "general_government"),
    ("lincoln", "NE", "municipal", "general_government"),
    ("ops", "NE", "education", "university_school"),
    ("wichita", "KS", "municipal", "general_government"),
    ("tulsa", "OK", "municipal", "general_government"),
    ("okc", "OK", "municipal", "general_government"),
    ("desmoines", "IA", "municipal", "general_government"),
    ("littlerock", "AR", "municipal", "general_government"),
    ("springfieldmo", "MO", "municipal", "general_government"),
)

_IW_SKIP = ("www", "mail", "staging", "test", "demo", "dev", "qa", "uat", "api", "help", "support", "status")


def _infer_iw_meta(slug: str) -> tuple[str, str]:
    sl = slug.lower()
    if any(k in sl for k in ("water", "saws", "utility", "energy", "mud", "river")):
        return "special_district", "water_sewer"
    if any(k in sl for k in ("isd", "school", "usd", "k-12", "k12", "edu", "college", "univ", "259")):
        return "education", "university_school"
    if "county" in sl:
        return "county", "general_government"
    if "coop" in sl:
        return "special_district", "other"
    return "municipal", "general_government"


def discover_ionwave_portals(*, max_verify: int = 120) -> list[SourceSpec]:
    """Discover and verify live *.ionwave.net public portals via HackerTarget, CertSpotter, urlscan, and DNS-prefiltered slugs."""
    hdr = {"User-Agent": BROWSER_UA}
    slug_meta: dict[str, tuple[str | None, str, str]] = {}
    for slug, st, jl, at in CANDIDATE_IONWAVE_SLUGS:
        slug_meta[slug.lower()] = (st, jl, at)

    # 1. HackerTarget passive DNS
    try:
        r = requests.get("https://api.hackertarget.com/hostsearch/?q=ionwave.net", headers=hdr, timeout=20)
        if r.status_code == 200 and "API count exceeded" not in r.text:
            for line in r.text.splitlines():
                host = line.split(",")[0].strip().lower()
                if host.endswith(".ionwave.net"):
                    sub = host[: -len(".ionwave.net")]
                    if "." not in sub and sub not in _IW_SKIP and not any(k in sub for k in ("staging", "test", "demo")):
                        if sub not in slug_meta:
                            jl, at = _infer_iw_meta(sub)
                            slug_meta[sub] = (None, jl, at)
    except Exception as exc:  # noqa: BLE001
        print(f"[discover:ionwave] hackertarget skipped: {exc}", flush=True)

    # 2. CertSpotter CT feed
    try:
        r = requests.get(
            "https://api.certspotter.com/v1/issuances",
            params={"domain": "ionwave.net", "include_subdomains": "true", "expand": "dns_names"},
            headers=hdr,
            timeout=20,
        )
        if r.status_code == 200:
            for item in r.json():
                for dns in item.get("dns_names") or []:
                    d = dns.lower().lstrip("*.")
                    if d.endswith(".ionwave.net"):
                        sub = d[: -len(".ionwave.net")]
                        if "." not in sub and sub not in _IW_SKIP and not any(k in sub for k in ("staging", "test", "demo")):
                            if sub not in slug_meta:
                                jl, at = _infer_iw_meta(sub)
                                slug_meta[sub] = (None, jl, at)
    except Exception as exc:  # noqa: BLE001
        print(f"[discover:ionwave] certspotter skipped: {exc}", flush=True)

    specs: list[SourceSpec] = []
    gov = RateGovernor(host="ionwave.net", max_rate=0.35, warmup_rate=0.30, warmup_requests=25, breaker_sleep_s=15.0)
    sess = requests.Session()
    sess.headers.update({"User-Agent": BROWSER_UA})

    checked = 0
    for slug in sorted(slug_meta.keys()):
        if checked >= max_verify:
            break
        host = f"{slug}.ionwave.net"
        if not dns_resolves(host):
            continue
        checked += 1
        try:
            resp = governed_call(gov, lambda _h=host: sess.get(f"https://{_h}/", timeout=(6, 15)))
        except ThrottleHalt:
            break
        except requests.RequestException:
            continue
        if resp.status_code != 200 or "SourcingEvents.aspx?e=" not in resp.text:
            continue

        # Extract human agency title from Login page if available
        m_ttl = re.search(r"<title>([^<]+)</title>", resp.text, re.I)
        raw_title = (m_ttl.group(1).strip() if m_ttl else "")
        agency = (
            raw_title.replace("- Login", "").strip()
            if raw_title and raw_title.lower() not in ("login", "supplier login", "ionwave")
            else f"{slug.upper()} (IonWave Portal)"
        )
        st, jl, at = slug_meta[slug]
        specs.append(
            SourceSpec(
                source_uid=f"ionwave:{slug}",
                adapter_family="ionwave",
                tenant_slug=slug,
                agency_name=agency[:240],
                normalized_agency_name=py_name_norm(agency.replace("(IonWave Portal)", "")),
                jurisdiction_level=jl,
                authority_type=at,
                state=st,
                county_fips=None,
                city=None,
                portal_url=f"https://{host}/Login.aspx",
            )
        )

    print(f"[discover:ionwave] verified {len(specs)} live IonWave portals (checked={checked})", flush=True)
    return specs


# ---------------------------------------------------------------------------
# 4. PublicPurchase (`www.publicpurchase.com`) Multi-Tenant Agency Roster
# ---------------------------------------------------------------------------
CANDIDATE_PUBLICPURCHASE_AGENCIES: tuple[tuple[str, str, str, str, str], ...] = (
    # (slug, state, agency_name, jurisdiction_level, authority_type)
    ("jacksoncomo", "MO", "Jackson County Missouri", "county", "general_government"),
    ("provo,ut", "UT", "City of Provo", "municipal", "general_government"),
    ("slc,ut", "UT", "Salt Lake City Corporation", "municipal", "general_government"),
    ("utahcounty,ut", "UT", "Utah County", "county", "general_government"),
    ("webercounty,ut", "UT", "Weber County", "county", "general_government"),
    ("daviscounty,ut", "UT", "Davis County", "county", "general_government"),
    ("ogdencity,ut", "UT", "Ogden City", "municipal", "general_government"),
    ("sandy,ut", "UT", "Sandy City", "municipal", "general_government"),
    ("orem,ut", "UT", "City of Orem", "municipal", "general_government"),
    ("stgeorge,ut", "UT", "City of St. George", "municipal", "general_government"),
    ("boise,id", "ID", "City of Boise", "municipal", "general_government"),
    ("adacounty,id", "ID", "Ada County", "county", "general_government"),
    ("meridian,id", "ID", "City of Meridian", "municipal", "general_government"),
    ("nampa,id", "ID", "City of Nampa", "municipal", "general_government"),
    ("idahofalls,id", "ID", "City of Idaho Falls", "municipal", "general_government"),
    ("washoecounty,nv", "NV", "Washoe County", "county", "general_government"),
    ("reno,nv", "NV", "City of Reno", "municipal", "general_government"),
    ("sparks,nv", "NV", "City of Sparks", "municipal", "general_government"),
    ("carsoncity,nv", "NV", "Carson City", "municipal", "general_government"),
    ("cheyenne,wy", "WY", "City of Cheyenne", "municipal", "general_government"),
    ("casper,wy", "WY", "City of Casper", "municipal", "general_government"),
    ("laramiecounty,wy", "WY", "Laramie County", "county", "general_government"),
    ("tetoncounty,wy", "WY", "Teton County", "county", "general_government"),
    ("larimer,co", "CO", "Larimer County", "county", "general_government"),
    ("weldcounty,co", "CO", "Weld County", "county", "general_government"),
    ("pueblo,co", "CO", "City of Pueblo", "municipal", "general_government"),
    ("spokane,wa", "WA", "City of Spokane", "municipal", "general_government"),
    ("clarkcounty,wa", "WA", "Clark County", "county", "general_government"),
    ("thurston,wa", "WA", "Thurston County", "county", "general_government"),
    ("kitsap,wa", "WA", "Kitsap County", "county", "general_government"),
    ("yakima,wa", "WA", "City of Yakima", "municipal", "general_government"),
    ("bellingham,wa", "WA", "City of Bellingham", "municipal", "general_government"),
    ("olympia,wa", "WA", "City of Olympia", "municipal", "general_government"),
)


def discover_publicpurchase_portals() -> list[SourceSpec]:
    """Register verified PublicPurchase public agency bid boards."""
    specs: list[SourceSpec] = []
    gov = RateGovernor(host="www.publicpurchase.com", max_rate=1.2, warmup_rate=1.0, warmup_requests=15, breaker_sleep_s=10.0)
    sess = requests.Session()
    sess.headers.update({"User-Agent": BROWSER_UA})

    for slug, st, agency, jl, at in CANDIDATE_PUBLICPURCHASE_AGENCIES:
        url = f"https://www.publicpurchase.com/gems/{slug}/buyer/public/publicInfo"
        try:
            resp = governed_call(gov, lambda _u=url: sess.get(_u, timeout=(6, 15)))
        except ThrottleHalt:
            break
        except requests.RequestException:
            continue
        if resp.status_code == 200 and "class=\"tabHome\"" in resp.text:
            clean_key = slug.replace(",", "_")
            specs.append(
                SourceSpec(
                    source_uid=f"publicpurchase:{clean_key}",
                    adapter_family="publicpurchase",
                    tenant_slug=slug,
                    agency_name=f"{agency} (PublicPurchase)",
                    normalized_agency_name=py_name_norm(agency),
                    jurisdiction_level=jl,
                    authority_type=at,
                    state=st,
                    county_fips=None,
                    city=None,
                    portal_url=url,
                )
            )

    print(f"[discover:publicpurchase] verified {len(specs)} live PublicPurchase agency boards", flush=True)
    return specs
