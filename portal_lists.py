"""List public PriceFull files on retailer portals outside the shared adapters."""
from datetime import timedelta
import re
from urllib.parse import urljoin, urlparse
from lxml import html

KT = "https://list-files.w5871031-kt.workers.dev/"
PORTALS = {"citymarket:citymarket":"https://www.citymarket-shops.co.il/",
           "netivhesed:netivhesed":"https://app.netiv-hesed.com/"}
def published(chain, client, today):
    if chain == "kt:kt":
        payload = client.get(KT).raise_for_status().json()
        rows = payload.get('data') if isinstance(payload, dict) else payload
        if not isinstance(rows, list): raise ValueError('KT listing must contain a data array')
        for row in rows:
            if row["type"]=="PriceFull" and urlparse(row["url"]).scheme=='https' and urlparse(row["url"]).hostname=="kt-prices.s3.eu-central-003.backblazeb2.com":
                yield row["name"],row["url"]
        return
    base = PORTALS[chain]
    for days in (0,1,2):
        date = (today-timedelta(days=days)).isoformat()
        netiv = chain.startswith("netivhesed:")
        params = {"FileType":"PriceFull","Date":date} if netiv else {"t":1,"f":1,"d":date}
        doc = html.fromstring(client.get(base,params=params).raise_for_status().content)
        for tr in doc.xpath("//tbody/tr"):
            cells = tr.xpath("./td")
            links = tr.xpath(".//a/@href")
            if not links: continue
            # Empty optional cells vary by portal layout; find the actual filename.
            names = [c.text_content().strip() for c in cells
                     if re.fullmatch(r'PriceFull[0-9-]+(?:\.xml)?\.(?:gz|xml|zip)', c.text_content().strip(), re.I)]
            if len(names) != 1: continue
            name = names[0]
            href = urljoin(base,links[0])
            if urlparse(href).scheme=='https' and urlparse(href).hostname==urlparse(base).hostname:
                yield name,href

def shufersal_store(client, number):
    """The blob URLs expire. Get each store's signed link just before download."""
    base = "https://prices.shufersal.co.il/FileObject/UpdateCategory"
    response = client.get(base,params={"catID":2,"storeId":number,"page":1})
    doc = html.fromstring(response.raise_for_status().content)
    for href in doc.xpath("//a/@href"):
        url = urlparse(href)
        if url.scheme=="https" and url.hostname=="pricesprodpublic.blob.core.windows.net":
            yield url.path.rsplit("/",1)[-1], href

def citymarket_registry(client, today):
    base=PORTALS["citymarket:citymarket"]
    for days in range(4):
        stamp=(today-timedelta(days=days)).isoformat()
        doc=html.fromstring(client.get(base,params={"t":3,"f":1,"d":stamp}).raise_for_status().content)
        for tr in doc.xpath("//tbody/tr"):
            name=tr.xpath("string(./td[3])").strip()
            links=tr.xpath(".//a/@href")
            if name.startswith("StoresFull7290000000003-") and links and links[0].startswith("/downloadFile/"):
                return client.get(urljoin(base,links[0])).raise_for_status().content
    raise ValueError("No citymarket registry")

def citymarket_stores(raw):
    """City Market wraps a collection of physical stores inside one Store tag."""
    from lxml import etree
    from israeli_prices import parse
    doc=etree.fromstring(raw,etree.XMLParser(resolve_entities=False,no_network=True))
    subchains=doc.find("SubChains")
    if subchains is None: raise ValueError("Missing City Market directory")
    for group in subchains.findall("./SubChainsXMLObject/SubChain"):
        stores=group.find("Stores")
        records=stores.findall("./SubChainStoresXMLObject/Store/SubChainStoreXMLObject")
        if not records: continue
        stores.clear()
        for record in records:
            record.tag="Store"
            stores.append(record)
        subchains.append(group)
    parsed=parse(etree.tostring(doc,encoding="utf-8"))
    if parsed.chain_id!="7290000000003" or not parsed.stores: raise ValueError("Empty City Market directory")
    return parsed
