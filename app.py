import streamlit as st
import pandas as pd
from supabase import create_client, Client
from datetime import datetime
import io
import time
import re
from xlsxwriter.utility import xl_col_to_name

# --- 1. System Config ---
st.set_page_config(page_title="Advanced WMS Picking System", layout="wide", page_icon="📦")

# --- Master_Pick_Data Headers (exact match to inventory file columns + WMS fields) ---
INVENTORY_HEADERS = [
    'Wh Id', 'Client Code', 'Pallet', 'Invoice Number', 'Location Id', 'Item Number',
    'Description', 'Lot Number', 'Actual Qty', 'Unavailable Qty', 'Uom', 'Status',
    'Mlp', 'Stored Attribute Id', 'Fifo Date', 'Expiration Date', 'Grn Number',
    'Gate Pass Id', 'Cust Dec No', 'Color', 'Size', 'Style', 'Supplier', 'Plant',
    'Client So', 'Client So Line', 'Po Cust Dec', 'Customer Ref Number', 'Item Id',
    'Invoice Number 1', 'Transaction', 'Order Type', 'Order Number', 'Store Order Number',
    'Customer Po Number', 'Partial Order Flag', 'Order Date', 'Load Id', 'Asn Number',
    'Po Number', 'Supplier Hu', 'New Item Number', 'Asn Line Number',
    'Received Gross Weight', 'Current Gross Weight', 'Received Net Weight',
    'Current Net Weight', 'Supplier Desc', 'Cbm', 'Container Type', 'Display Item Number',
    'Old Item Number', 'Inventory Type', 'Type Qc', 'Vendor Name', 'Manufacture Date',
    'Suom', 'S Qty', 'Pick Id', 'Downloaded Date',
]

WMS_FIELDS = ['Batch ID', 'SO Number', 'Generated Load ID', 'Country Name', 'Pick Quantity', 'Remark']
MASTER_PICK_HEADERS = INVENTORY_HEADERS + WMS_FIELDS
HEADER_LOWER_MAP = {h.strip().lower(): h for h in MASTER_PICK_HEADERS}

SHEET_HEADERS = {
    "Load_History": ['Batch ID', 'Generated Load ID', 'SO Number', 'Country Name', 'SHIP MODE', 'Date', 'Pick Status'],
    "Summary_Data": ['Batch ID', 'SO Number', 'Load ID', 'UPC', 'Country', 'Ship Mode', 'Requested', 'Picked', 'Variance', 'Status'],
    # ── UPDATED: Invoice Number + Grn Number added to Master_Partial_Data ──
    "Master_Partial_Data": ['Batch ID', 'SO Number', 'Pallet', 'Supplier', 'Load ID', 'Country Name',
                             'Actual Qty', 'Partial Qty', 'Gen Pallet ID', 'Balance Qty',
                             'Location Id', 'Lot Number', 'Color', 'Size', 'Style', 'Customer Po Number',
                             'Vendor Name', 'Invoice Number', 'Grn Number'],
    "Master_Pick_Data": MASTER_PICK_HEADERS,
    "Damage_Items": ['Pallet', 'Actual Qty', 'Remark', 'Date Added', 'Added By'],
    "Vendor_Maintain": ['Vendor Name', 'Country'],
}

# --- DB column name mapping: app header → supabase column ---
PICK_COL_MAP = {
    'Wh Id': 'wh_id', 'Client Code': 'client_code', 'Pallet': 'pallet',
    'Invoice Number': 'invoice_number', 'Location Id': 'location_id', 'Item Number': 'item_number',
    'Description': 'description', 'Lot Number': 'lot_number', 'Actual Qty': 'actual_qty',
    'Unavailable Qty': 'unavailable_qty', 'Uom': 'uom', 'Status': 'status', 'Mlp': 'mlp',
    'Stored Attribute Id': 'stored_attribute_id', 'Fifo Date': 'fifo_date',
    'Expiration Date': 'expiration_date', 'Grn Number': 'grn_number', 'Gate Pass Id': 'gate_pass_id',
    'Cust Dec No': 'cust_dec_no', 'Color': 'color', 'Size': 'size', 'Style': 'style',
    'Supplier': 'supplier', 'Plant': 'plant', 'Client So': 'client_so', 'Client So Line': 'client_so_line',
    'Po Cust Dec': 'po_cust_dec', 'Customer Ref Number': 'customer_ref_number', 'Item Id': 'item_id',
    'Invoice Number 1': 'invoice_number1', 'Transaction': 'transaction', 'Order Type': 'order_type',
    'Order Number': 'order_number', 'Store Order Number': 'store_order_number',
    'Customer Po Number': 'customer_po_number', 'Partial Order Flag': 'partial_order_flag',
    'Order Date': 'order_date', 'Load Id': 'load_id', 'Asn Number': 'asn_number',
    'Po Number': 'po_number', 'Supplier Hu': 'supplier_hu', 'New Item Number': 'new_item_number',
    'Asn Line Number': 'asn_line_number', 'Received Gross Weight': 'received_gross_weight',
    'Current Gross Weight': 'current_gross_weight', 'Received Net Weight': 'received_net_weight',
    'Current Net Weight': 'current_net_weight', 'Supplier Desc': 'supplier_desc', 'Cbm': 'cbm',
    'Container Type': 'container_type', 'Display Item Number': 'display_item_number',
    'Old Item Number': 'old_item_number', 'Inventory Type': 'inventory_type', 'Type Qc': 'type_qc',
    'Vendor Name': 'vendor_name', 'Manufacture Date': 'manufacture_date', 'Suom': 'suom',
    'S Qty': 's_qty', 'Pick Id': 'pick_id', 'Downloaded Date': 'downloaded_date',
    'Batch ID': 'batch_id', 'SO Number': 'so_number', 'Generated Load ID': 'generated_load_id',
    'Country Name': 'country_name', 'Pick Quantity': 'pick_quantity', 'Remark': 'remark',
}
PICK_COL_MAP_REV = {v: k for k, v in PICK_COL_MAP.items()}

# ── UPDATED: Invoice Number + Grn Number added to PARTIAL_COL_MAP ──
PARTIAL_COL_MAP = {
    'Batch ID': 'batch_id', 'SO Number': 'so_number', 'Pallet': 'pallet', 'Supplier': 'supplier',
    'Load ID': 'load_id', 'Country Name': 'country_name', 'Actual Qty': 'actual_qty',
    'Partial Qty': 'partial_qty', 'Gen Pallet ID': 'gen_pallet_id', 'Balance Qty': 'balance_qty',
    'Location Id': 'location_id', 'Lot Number': 'lot_number', 'Color': 'color', 'Size': 'size',
    'Style': 'style', 'Customer Po Number': 'customer_po_number',
    'Vendor Name': 'vendor_name',
    'Invoice Number': 'invoice_number',
    'Grn Number': 'grn_number',
}
PARTIAL_COL_MAP_REV = {v: k for k, v in PARTIAL_COL_MAP.items()}

HISTORY_COL_MAP = {
    'Batch ID': 'batch_id', 'Generated Load ID': 'generated_load_id', 'SO Number': 'so_number',
    'Country Name': 'country_name', 'SHIP MODE': 'ship_mode', 'Date': 'date', 'Pick Status': 'pick_status',
}
HISTORY_COL_MAP_REV = {v: k for k, v in HISTORY_COL_MAP.items()}

SUMMARY_COL_MAP = {
    'Batch ID': 'batch_id', 'SO Number': 'so_number', 'Load ID': 'load_id', 'UPC': 'upc',
    'Country': 'country', 'Ship Mode': 'ship_mode', 'Requested': 'requested', 'Picked': 'picked',
    'Variance': 'variance', 'Status': 'status',
}
SUMMARY_COL_MAP_REV = {v: k for k, v in SUMMARY_COL_MAP.items()}

DAMAGE_COL_MAP = {
    'Pallet': 'pallet', 'Actual Qty': 'actual_qty', 'Remark': 'remark',
    'Date Added': 'date_added', 'Added By': 'added_by',
}
DAMAGE_COL_MAP_REV = {v: k for k, v in DAMAGE_COL_MAP.items()}

USERS_COL_MAP = {
    'Username': 'username', 'Password': 'password', 'Role': 'role',
}
USERS_COL_MAP_REV = {v: k for k, v in USERS_COL_MAP.items()}

VENDOR_COL_MAP = {
    'Vendor Name': 'vendor_name',
    'Country':     'country',
}
VENDOR_COL_MAP_REV = {v: k for k, v in VENDOR_COL_MAP.items()}

# ── NEW: old_history_master — pallet reference (blank-fill source) ────────────
OLDMASTER_COL_MAP = {
    'Pallet': 'pallet', 'Vendor Name': 'vendor_name', 'Invoice Number': 'invoice_number',
    'Fifo Date': 'fifo_date', 'Grn Number': 'grn_number', 'Client So': 'client_so',
    'Supplier Hu': 'supplier_hu', 'Supplier': 'supplier', 'Lot Number': 'lot_number',
    'Style': 'style', 'Color': 'color', 'Size': 'size', 'Client So 2': 'client_so_2',
    'Uploaded By': 'uploaded_by', 'Uploaded At': 'uploaded_at',
}
OLDMASTER_COL_MAP_REV = {v: k for k, v in OLDMASTER_COL_MAP.items()}

# ── NEW: old_history — deleted pick/partial archive (blank-fill source) ───────
# මෙය කලින් DBManager._COL_MAP එකේ තිබුනේ නෑ — ඒ නිසා read_table("old_history")
# raw snake_case columns return කළා. දැන් app headers ලෙස rename වේ.
OLDHIST_COL_MAP = {
    'Source Table': 'source_table', 'Deleted At': 'deleted_at', 'Deleted By': 'deleted_by',
    'Delete Reason': 'delete_reason',
    'Wh Id': 'wh_id', 'Client Code': 'client_code', 'Pallet': 'pallet',
    'Invoice Number': 'invoice_number', 'Location Id': 'location_id',
    'Item Number': 'item_number', 'Description': 'description', 'Lot Number': 'lot_number',
    'Actual Qty': 'actual_qty', 'Unavailable Qty': 'unavailable_qty', 'Uom': 'uom',
    'Status': 'status', 'Mlp': 'mlp', 'Stored Attribute Id': 'stored_attribute_id',
    'Fifo Date': 'fifo_date', 'Expiration Date': 'expiration_date', 'Grn Number': 'grn_number',
    'Gate Pass Id': 'gate_pass_id', 'Cust Dec No': 'cust_dec_no', 'Color': 'color',
    'Size': 'size', 'Style': 'style', 'Supplier': 'supplier', 'Plant': 'plant',
    'Client So': 'client_so', 'Client So Line': 'client_so_line', 'Po Cust Dec': 'po_cust_dec',
    'Customer Ref Number': 'customer_ref_number', 'Item Id': 'item_id',
    'Invoice Number 1': 'invoice_number1', 'Transaction': 'transaction', 'Order Type': 'order_type',
    'Order Number': 'order_number', 'Store Order Number': 'store_order_number',
    'Customer Po Number': 'customer_po_number', 'Partial Order Flag': 'partial_order_flag',
    'Order Date': 'order_date', 'Load Id': 'load_id', 'Asn Number': 'asn_number',
    'Po Number': 'po_number', 'Supplier Hu': 'supplier_hu', 'New Item Number': 'new_item_number',
    'Asn Line Number': 'asn_line_number', 'Received Gross Weight': 'received_gross_weight',
    'Current Gross Weight': 'current_gross_weight', 'Received Net Weight': 'received_net_weight',
    'Current Net Weight': 'current_net_weight', 'Supplier Desc': 'supplier_desc', 'Cbm': 'cbm',
    'Container Type': 'container_type', 'Display Item Number': 'display_item_number',
    'Old Item Number': 'old_item_number', 'Inventory Type': 'inventory_type', 'Type Qc': 'type_qc',
    'Vendor Name': 'vendor_name', 'Manufacture Date': 'manufacture_date', 'Suom': 'suom',
    'S Qty': 's_qty', 'Pick Id': 'pick_id', 'Downloaded Date': 'downloaded_date',
    'Batch ID': 'batch_id', 'SO Number': 'so_number', 'Generated Load ID': 'generated_load_id',
    'Country Name': 'country_name', 'Pick Quantity': 'pick_quantity', 'Remark': 'remark',
    'Partial Qty': 'partial_qty', 'Gen Pallet ID': 'gen_pallet_id', 'Balance Qty': 'balance_qty',
}
OLDHIST_COL_MAP_REV = {v: k for k, v in OLDHIST_COL_MAP.items()}


# ── NEW: inventory_status table ────────────────────────────────────────────────
# Uploaded Inventory එක මෙම වෙනම DB එකට save වේ. 'Status' (proc_status) column එක
# logic වලින් 'D' ලෙස update වේ. Inventory upload කරද්දී මෙම table එක clear වේ.
INVSTATUS_COL_MAP = {
    'Wh Id': 'wh_id', 'Client Code': 'client_code', 'Pallet': 'pallet',
    'Invoice Number': 'invoice_number', 'Location Id': 'location_id',
    'Item Number': 'item_number', 'Description': 'description', 'Lot Number': 'lot_number',
    'Actual Qty': 'actual_qty', 'Uom': 'uom', 'Fifo Date': 'fifo_date',
    'Grn Number': 'grn_number', 'Color': 'color', 'Size': 'size', 'Style': 'style',
    'Supplier': 'supplier', 'Client So': 'client_so', 'Client So 2': 'client_so_2',
    'Supplier Hu': 'supplier_hu', 'Inventory Type': 'inventory_type',
    'Vendor Name': 'vendor_name', 'Pick Id': 'pick_id',
    # ── report output / processing fields ──
    'Pick Quantity': 'pick_quantity', 'Allocated': 'allocated',
    'Destination Country': 'destination_country', 'Order NO': 'order_no',
    'ATS': 'ats', 'QC Repair': 'qc_repair', 'COO': 'coo', 'Balance Qty': 'balance_qty',
    'Status': 'proc_status', 'Row Order': 'row_order',
    'Remark': 'remark',                       # ── FIX: Remark එක DB එකට save වුනේ නෑ ──
}
INVSTATUS_COL_MAP_REV = {v: k for k, v in INVSTATUS_COL_MAP.items()}

# CREATE TABLE SQL (Supabase) — මෙය එක් වරක් run කරන්න:
INVENTORY_STATUS_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS inventory_status (
    id                  bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    wh_id               text, client_code text, pallet text, invoice_number text,
    location_id         text, item_number text, description text, lot_number text,
    actual_qty          numeric, uom text, fifo_date text, grn_number text,
    color               text, size text, style text, supplier text, client_so text,
    client_so_2         text, supplier_hu text, inventory_type text, vendor_name text,
    pick_id             text,
    pick_quantity       numeric, allocated numeric, destination_country text,
    order_no            text, ats numeric, qc_repair numeric, coo text,
    balance_qty         numeric, proc_status text, row_order bigint,
    remark              text,
    created_at          timestamptz DEFAULT now()
);

-- දැනටමත් table එක තියෙනවා නම් මේ දෙක පමණක් run කරන්න:
ALTER TABLE inventory_status ADD COLUMN IF NOT EXISTS remark      text;
ALTER TABLE inventory_status ADD COLUMN IF NOT EXISTS location_id text;
"""


# ── DB column → SQL type (missing column එකක් හම්බුනොත් ALTER statement හදන්න) ──
MISSING_COL_TYPES = {
    'actual_qty': 'numeric', 'unavailable_qty': 'numeric', 'pick_quantity': 'numeric',
    'allocated': 'numeric', 'ats': 'numeric', 'qc_repair': 'numeric',
    'balance_qty': 'numeric', 'partial_qty': 'numeric', 's_qty': 'numeric',
    'requested': 'numeric', 'picked': 'numeric', 'variance': 'numeric',
    'cbm': 'numeric', 'asn_line_number': 'numeric',
    'received_gross_weight': 'numeric', 'current_gross_weight': 'numeric',
    'received_net_weight': 'numeric', 'current_net_weight': 'numeric',
    'row_order': 'bigint',
}


# ── Helpers ───────────────────────────────────────────────────────────────────

# 🐛 FIX: pandas version එක අනුව missing value එකක් str() කරද්දී 'nan', 'None',
# 'NaT', '<NA>' යනාදී විවිධ ආකාරයෙන් එනවා. පරණ code එක check කළේ 'nan'/'None'
# විතරයි — ඒ නිසා pandas 2.x/3.x nullable dtypes එක්ක '<NA>' කියන string එක
# report එකේ real value එකක් විදිහට යනවා. දැන් ඔක්කොම blank ලෙස handle වේ.
BLANK_TOKENS = {'', 'nan', 'none', 'nat', '<na>'}


def sv(v) -> str:
    """Safe string value — missing/NA tokens සියල්ල '' බවට පත් කරයි."""
    if v is None:
        return ''
    try:
        if pd.isna(v):
            return ''
    except (TypeError, ValueError):
        pass
    s = str(v).strip()
    return '' if s.lower() in BLANK_TOKENS else s


def show_confetti():
    st.markdown("""
    <style>
    @keyframes confetti-fall {
        0%   { transform: translateY(-20px) rotate(0deg); opacity:1; }
        100% { transform: translateY(100vh) rotate(720deg); opacity:0; }
    }
    .confetti-piece {
        position: fixed; width: 10px; height: 10px; top: -20px;
        animation: confetti-fall linear forwards; z-index: 9999; border-radius: 2px;
    }
    </style>
    <script>
    (function(){
        const colors = ['#e74c3c','#3498db','#2ecc71','#f39c12','#9b59b6','#1abc9c','#e67e22','#e91e63'];
        const container = document.body;
        for(let i=0;i<80;i++){
            const el = document.createElement('div');
            el.className='confetti-piece';
            el.style.left = Math.random()*100+'vw';
            el.style.background = colors[Math.floor(Math.random()*colors.length)];
            el.style.animationDuration = (1.5+Math.random()*2)+'s';
            el.style.animationDelay = (Math.random()*1.5)+'s';
            el.style.width = (6+Math.random()*8)+'px';
            el.style.height = (6+Math.random()*8)+'px';
            container.appendChild(el);
            setTimeout(()=>el.remove(), 4000);
        }
    })();
    </script>
    """, unsafe_allow_html=True)

def footer_branding():
    st.markdown("""
    <style>
    .footer { position:fixed; left:0; bottom:0; width:100%; background-color:transparent;
              color:#888888; text-align:center; font-size:13px; padding:10px;
              font-weight:bold; z-index:100; }
    </style>
    <div class="footer">Developed by Ishanka Madusanka</div>
    """, unsafe_allow_html=True)


# ── Supabase Client ───────────────────────────────────────────────────────────

@st.cache_resource
def get_supabase_client() -> Client:
    url  = st.secrets["supabase"]["url"]
    key  = st.secrets["supabase"]["service_role_key"]   # service role — bypasses RLS
    return create_client(url, key)


# ── DB Manager ────────────────────────────────────────────────────────────────

class DBManager:
    # ⚡ SPEED FIX: Streamlit සෑම rerun එකකදීම මුළු script එකම නැවත run වන නිසා
    # class-level dict එකක් cache එකක් විදිහට වැඩ කරන්නේ නැහැ (හැම click එකකදීම
    # reset වී Supabase එකට නැවත call යනවා). ඒ නිසා cache එක st.session_state
    # තුළ තබයි — rerun අතරේ survive වේ. TTL එකත් 30s → 300s (5 min).
    _cache_ttl: int = 300

    _COL_MAP = {
        "master_pick_data":    PICK_COL_MAP,
        "master_partial_data": PARTIAL_COL_MAP,
        "load_history":        HISTORY_COL_MAP,
        "summary_data":        SUMMARY_COL_MAP,
        "damage_items":        DAMAGE_COL_MAP,
        "users":               USERS_COL_MAP,
        "vendor_maintain":     VENDOR_COL_MAP,
        "inventory_status":    INVSTATUS_COL_MAP,
        "old_history":         OLDHIST_COL_MAP,
        "old_history_master":  OLDMASTER_COL_MAP,
    }
    _COL_MAP_REV = {
        "master_pick_data":    PICK_COL_MAP_REV,
        "master_partial_data": PARTIAL_COL_MAP_REV,
        "load_history":        HISTORY_COL_MAP_REV,
        "summary_data":        SUMMARY_COL_MAP_REV,
        "damage_items":        DAMAGE_COL_MAP_REV,
        "users":               USERS_COL_MAP_REV,
        "vendor_maintain":     VENDOR_COL_MAP_REV,
        "inventory_status":    INVSTATUS_COL_MAP_REV,
        "old_history":         OLDHIST_COL_MAP_REV,
        "old_history_master":  OLDMASTER_COL_MAP_REV,
    }

    @classmethod
    def _table_key(cls, sheet_name: str) -> str:
        return sheet_name.lower().replace(" ", "_")

    @classmethod
    def _store(cls) -> dict:
        """Rerun අතරේ survive වන cache dict එක (st.session_state තුළ)."""
        if '_db_cache' not in st.session_state:
            st.session_state['_db_cache'] = {}
        return st.session_state['_db_cache']

    @classmethod
    def invalidate(cls, sheet_name=None):
        store = cls._store()
        if sheet_name:
            base = cls._table_key(sheet_name)
            for k in [k for k in list(store.keys()) if k == base or k.startswith(base + "::")]:
                store.pop(k, None)
        else:
            store.clear()

    @classmethod
    def _db_to_app_df(cls, table_key: str, records: list) -> pd.DataFrame:
        if not records:
            return pd.DataFrame()
        df = pd.DataFrame(records)
        df.drop(columns=[c for c in ['id', 'created_at'] if c in df.columns], inplace=True, errors='ignore')
        col_rev = cls._COL_MAP_REV.get(table_key, {})
        df.rename(columns=col_rev, inplace=True)
        return df

    @classmethod
    def _app_row_to_db(cls, table_key: str, row: dict) -> dict:
        # 🐛 FIX: කලින් `v in (None, 'nan', 'None', '')` කියලා check කළා. ඒකෙ
        # ප්‍රශ්න දෙකක් තිබුනා —
        #   1. v = pd.NA නම් `in` comparison එක TypeError ("boolean value of NA
        #      is ambiguous") throw කරලා insert එකම fail වුනා.
        #   2. v = float('nan') නම් tuple එකේ නැති නිසා NaN එහෙම්මම payload එකට
        #      ගියා → json.dumps එකෙන් `NaN` token එකක් (invalid JSON) → PostgREST
        #      එකෙන් 400. දැන් සියලු NA/blank tokens None බවට පත් වේ.
        col_map = cls._COL_MAP.get(table_key, {})
        out = {}
        for k, v in row.items():
            db_col = col_map.get(k, k.lower().replace(" ", "_"))
            out[db_col] = None if sv(v) == '' else v
        return out

    @classmethod
    def read_table(cls, table_name: str, force: bool = False, columns: list = None) -> pd.DataFrame:
        """
        columns=None  → මුළු table එකම (කලින් වගේම).
        columns=[...] → අවශ්‍ය columns පමණක් fetch කරයි (⚡ Dashboard speed).
        """
        key = cls._table_key(table_name)
        col_map = cls._COL_MAP.get(key, {})
        db_cols = None
        if columns:
            db_cols = [col_map.get(c, str(c).strip().lower().replace(" ", "_")) for c in columns]
        cache_key = key if not db_cols else f"{key}::cols::{','.join(sorted(db_cols))}"

        store = cls._store()
        now = time.time()
        if not force and cache_key in store:
            ts, df = store[cache_key]
            if (now - ts) < cls._cache_ttl:
                return df.copy()
        try:
            sb = get_supabase_client()
            select_expr = ",".join(db_cols) if db_cols else "*"
            all_records = []
            offset = 0
            page_size = 1000
            # ── 🐛 FIX: ORDER BY නැතුව .range() pagination කරද්දී PostgreSQL row
            #    order එක guarantee කරන්නේ නෑ → page අතර rows duplicate/missing විය හැක,
            #    තවද "අලුත්→පරණ" order එකත් වැරදෙනවා. දැන් id අනුව ascending order කරයි,
            #    ඒ නිසා .iloc[::-1] = නියම newest-first. (id නැති table එකකදී fallback.)
            _use_order = True
            while True:
                try:
                    q = sb.table(key).select(select_expr)
                    if _use_order:
                        q = q.order('id', desc=False)
                    res = q.range(offset, offset + page_size - 1).execute()
                except Exception:
                    if not _use_order:
                        raise
                    _use_order = False          # id column නෑ → order නැතුව retry
                    all_records, offset = [], 0
                    continue
                batch = res.data or []
                all_records.extend(batch)
                if len(batch) < page_size:
                    break
                offset += page_size
            df = cls._db_to_app_df(key, all_records)
            store[cache_key] = (time.time(), df)
            return df.copy()
        except Exception as e:
            st.warning(f"DB read error ({table_name}): {e}")
            if cache_key in store:
                return store[cache_key][1].copy()
            return pd.DataFrame()

    @classmethod
    def count_rows(cls, table_name: str, force: bool = False) -> int:
        """⚡ මුළු table එක download නොකර row count එක පමණක් ගනී."""
        key = cls._table_key(table_name)
        cache_key = f"{key}::count"
        store = cls._store()
        now = time.time()
        if not force and cache_key in store:
            ts, val = store[cache_key]
            if (now - ts) < cls._cache_ttl:
                return val
        try:
            sb = get_supabase_client()
            res = sb.table(key).select("id", count="exact").limit(1).execute()
            cnt = int(res.count or 0)
            store[cache_key] = (time.time(), cnt)
            return cnt
        except Exception:
            return 0

    @classmethod
    def batch_read(cls, table_names: list, force: bool = False) -> dict:
        return {name: cls.read_table(name, force=force) for name in table_names}

    # ══════════════════════════════════════════════════════════════════════
    # 🐛 SCHEMA-SAFE WRITES
    #   Supabase table එකේ column එකක් නැති වුනොත් (ALTER TABLE run කරලා නැති,
    #   හෝ PostgREST schema cache එක refresh වෙලා නැති), කලින් insert එක
    #   මුළුමනින්ම fail වුනා — _overwrite_table එකේදී delete කරලා ඉවරයි නිසා
    #   table එකේ data එක නැති වුනා. දැන්:
    #     1. delete කරන්න කලින් pre-flight column check එකක් (non-destructive)
    #     2. නැති columns auto-drop කරලා warning එකක් + හරියටම ඕන SQL එක පෙන්වයි
    #     3. insert එකේදීත් retry safety net එකක්
    # ══════════════════════════════════════════════════════════════════════
    _MISSING_COL_RES = [
        re.compile(r"Could not find the '([^']+)' column", re.IGNORECASE),
        re.compile(r'column\s+(?:[\w"]+\.)?"?(\w+)"?\s+does not exist', re.IGNORECASE),
    ]

    @classmethod
    def _missing_col(cls, err):
        """Error message එකෙන් නැති column එකේ නම extract කරයි."""
        msg = str(err)
        for pat in cls._MISSING_COL_RES:
            m = pat.search(msg)
            if m:
                return m.group(1)
        return None

    @classmethod
    def _filter_valid_columns(cls, key: str, cols: list):
        """DB එකේ ඇත්තටම තියෙන columns පමණක් return කරයි.
        select ... limit(1) probe එකක් — කිසිම data එකක් වෙනස් වෙන්නේ නෑ.
        Returns (valid_cols, dropped_cols)."""
        cols = [c for c in cols]
        dropped = []
        if not cols:
            return cols, dropped
        try:
            sb = get_supabase_client()
        except Exception:
            return cols, dropped
        for _ in range(len(cols) + 1):
            if not cols:
                break
            try:
                sb.table(key).select(",".join(cols)).limit(1).execute()
                return cols, dropped
            except Exception as e:
                bad = cls._missing_col(e)
                if bad is None or bad not in cols:
                    break          # වෙනත් error එකක් — probe එක skip කරයි
                cols.remove(bad)
                dropped.append(bad)
        return cols, dropped

    @classmethod
    def _insert_chunks(cls, key: str, rows: list, chunk_size: int = 500):
        """Rows insert කරයි. නැති column එකක් හම්බුනොත් ඒක drop කරලා,
        දැනටමත් insert වුනු chunks නැවත නොයවා, ඉතුරු ටික insert කරයි.
        Returns dropped column list."""
        if not rows:
            return []
        # ── සියලු rows එකම key set එකකට normalize (uniform payload) ──
        all_keys, seen = [], set()
        for r in rows:
            for k in r.keys():
                if k not in seen:
                    seen.add(k)
                    all_keys.append(k)
        work = [{k: r.get(k, None) for k in all_keys} for r in rows]

        sb = get_supabase_client()
        dropped, start = [], 0
        while True:
            try:
                i = start
                while i < len(work):
                    sb.table(key).insert(work[i:i + chunk_size]).execute()
                    i += chunk_size
                    start = i                      # progress save
                return dropped
            except Exception as e:
                bad = cls._missing_col(e)
                if bad is None or bad in dropped:
                    raise
                dropped.append(bad)
                work = [{k: v for k, v in r.items() if k != bad} for r in work]

    @classmethod
    def _warn_missing_cols(cls, table_name: str, dropped: list):
        if not dropped:
            return
        alters = "\n".join(
            f"ALTER TABLE {cls._table_key(table_name)} "
            f"ADD COLUMN IF NOT EXISTS {c} {MISSING_COL_TYPES.get(c, 'text')};"
            for c in dropped
        )
        st.warning(
            f"⚠️ **{table_name}** table එකේ මේ columns නෑ — ඒවා නැතුව save කළා: "
            f"**{', '.join(dropped)}**\n\n"
            "Supabase → SQL Editor එකේ මේක run කරන්න (අන්තිම line එක "
            "schema cache එක refresh කරයි):"
        )
        st.code(alters + "\n\nNOTIFY pgrst, 'reload schema';", language="sql")

    @classmethod
    def insert_rows(cls, table_name: str, rows: list) -> bool:
        if not rows:
            return True
        key = cls._table_key(table_name)
        try:
            db_rows = [cls._app_row_to_db(key, r) for r in rows]
            dropped = cls._insert_chunks(key, db_rows)
            cls._warn_missing_cols(table_name, dropped)
            cls.invalidate(table_name)
            return True
        except Exception as e:
            st.error(f"DB insert error ({table_name}): {e}")
            return False

    @classmethod
    def delete_where(cls, table_name: str, column: str, values: list) -> int:
        if not values:
            return 0
        key = cls._table_key(table_name)
        col_map = cls._COL_MAP.get(key, {})
        db_col = col_map.get(column, column.lower().replace(" ", "_"))
        try:
            sb = get_supabase_client()
            res = sb.table(key).delete().in_(db_col, [str(v) for v in values]).execute()
            cls.invalidate(table_name)
            deleted = len(res.data) if res.data else 0
            return deleted
        except Exception as e:
            st.error(f"DB delete error ({table_name}): {e}")
            return 0

    @classmethod
    def delete_where_eq(cls, table_name: str, column: str, value) -> int:
        key = cls._table_key(table_name)
        col_map = cls._COL_MAP.get(key, {})
        db_col = col_map.get(column, column.lower().replace(" ", "_"))
        try:
            sb = get_supabase_client()
            res = sb.table(key).delete().eq(db_col, str(value)).execute()
            cls.invalidate(table_name)
            return len(res.data) if res.data else 0
        except Exception as e:
            st.error(f"DB delete error ({table_name}): {e}")
            return 0

    @classmethod
    def delete_match_keys(cls, table_name: str, keys: list, key_cols: list) -> int:
        if not keys:
            return 0
        try:
            df = cls.read_table(table_name, force=True)
            if df.empty:
                return 0
            initial = len(df)
            def _make_key(row):
                parts = []
                for c in key_cols:
                    val = str(row.get(c, '')).strip()
                    if c == 'Actual Qty':
                        try:
                            f = float(val)
                            val = str(f)
                        except:
                            pass
                    parts.append(val)
                return "_".join(parts)
            df_keys = df.apply(_make_key, axis=1)
            filtered = df[~df_keys.isin(set(keys))].reset_index(drop=True)
            deleted = initial - len(filtered)
            if deleted > 0:
                if not cls._overwrite_table(table_name, filtered):
                    return 0          # 🐛 FIX: write එක fail නම් 0 return කරයි
            return deleted
        except Exception as e:
            st.error(f"DB composite delete error: {e}")
            return 0

    @classmethod
    def _overwrite_table(cls, table_name: str, df: pd.DataFrame) -> bool:
        """Clear + insert. 🐛 FIX: කලින් delete එක මුලින්ම කරලා, insert එක fail
        වුනොත් table එකේ data එක සම්පූර්ණයෙන් නැති වුනා. දැන් —
          1. delete කරන්න **කලින්** column pre-flight check එකක්
          2. insert fail වුනොත් පරණ data එක restore කරයි.

        🐛 FIX: කලින් මෙය කිසිම දෙයක් return කළේ නෑ — error එකක් ආවත් outer
        except එකෙන් ගිල දාලා silently return වුනා. ඒ නිසා call කරන තැන්වල
        "✅ save කළා" කියලා message එකක් පෙන්නුවා, ඇත්තටම save වෙලා නැති වුනත්.
        දැන් success/failure එක bool එකකින් return කරයි."""
        key = cls._table_key(table_name)
        try:
            sb = get_supabase_client()

            # ── STEP 1: rows build කරයි (delete කරන්න කලින්) ──
            rows = []
            if not df.empty:
                col_map = cls._COL_MAP.get(key, {})
                for _, row in df.iterrows():
                    db_row = {}
                    for c in df.columns:
                        db_col = col_map.get(c, str(c).lower().replace(" ", "_"))
                        val = row[c]
                        try:
                            _na = pd.isna(val)
                        except (TypeError, ValueError):
                            _na = False
                        if _na or str(val).strip() in ('', 'nan', 'None', 'NaN', 'NaT', '<NA>'):
                            db_row[db_col] = None
                        else:
                            db_row[db_col] = val
                    rows.append(db_row)

            # ── STEP 2: PRE-FLIGHT — DB එකේ නැති columns delete කරන්න කලින්ම හොයයි ──
            dropped = []
            if rows:
                valid, dropped = cls._filter_valid_columns(key, list(rows[0].keys()))
                if dropped:
                    keep = set(valid)
                    rows = [{k: v for k, v in r.items() if k in keep} for r in rows]

            # ── STEP 3: පරණ data එක backup (cache එකෙන් — බොහෝ විට free) ──
            backup_rows = []
            try:
                old_df = cls.read_table(table_name)
                if not old_df.empty:
                    backup_rows = [cls._app_row_to_db(key, r) for r in old_df.to_dict('records')]
            except Exception:
                backup_rows = []

            # ── STEP 4: delete → insert ──
            sb.table(key).delete().neq('id', -1).execute()
            cls.invalidate(table_name)
            try:
                if rows:
                    dropped += cls._insert_chunks(key, rows)
            except Exception as ins_err:
                # ── insert fail → පරණ data එක ආපහු දාන්න try කරයි ──
                restored = 0
                if backup_rows:
                    try:
                        vb, _ = cls._filter_valid_columns(key, list(backup_rows[0].keys()))
                        kb = set(vb)
                        cls._insert_chunks(key, [{k: v for k, v in r.items() if k in kb}
                                                 for r in backup_rows])
                        restored = len(backup_rows)
                    except Exception:
                        restored = 0
                cls.invalidate(table_name)
                if restored:
                    st.error(f"❌ {table_name} insert fail වුනා — පරණ rows **{restored}** "
                             f"restore කළා. Error: {ins_err}")
                else:
                    st.error(f"❌ {table_name} insert fail වුනා: {ins_err}")
                raise

            cls._warn_missing_cols(table_name, sorted(set(dropped)))
            cls.invalidate(table_name)
            return True
        except Exception as e:
            st.error(f"DB overwrite error ({table_name}): {e}")
            return False

    @classmethod
    def update_cell(cls, table_name: str, match_col: str, match_val, update_col: str, new_val) -> bool:
        key = cls._table_key(table_name)
        col_map = cls._COL_MAP.get(key, {})
        db_match = col_map.get(match_col, match_col.lower().replace(" ", "_"))
        db_update = col_map.get(update_col, update_col.lower().replace(" ", "_"))
        try:
            sb = get_supabase_client()
            sb.table(key).update({db_update: new_val}).eq(db_match, str(match_val)).execute()
            cls.invalidate(table_name)
            return True
        except Exception as e:
            st.error(f"DB update error: {e}")
            return False

    @classmethod
    def clear_table(cls, table_name: str) -> bool:
        """Delete ALL rows from a table (used to reset inventory_status on each upload)."""
        key = cls._table_key(table_name)
        try:
            sb = get_supabase_client()
            sb.table(key).delete().neq('id', -1).execute()
            cls.invalidate(table_name)
            return True
        except Exception as e:
            st.warning(f"DB clear error ({table_name}): {e}")
            return False

    @classmethod
    def replace_table(cls, table_name: str, df: pd.DataFrame) -> bool:
        """Clear a table then insert the given DataFrame (clear + bulk insert).
        Returns True only if the write really succeeded."""
        try:
            return cls._overwrite_table(table_name, df)
        except Exception as e:
            st.error(f"DB replace error ({table_name}): {e}")
            return False


# ── Drop-in compatibility helpers ──────────────────────────────────────────────

def get_safe_dataframe(sh, sheet_name, retries=3):
    return DBManager.read_table(sheet_name)


# ── Vendor lookup helper ──────────────────────────────────────────────────────

def get_vendor_country_map() -> dict:
    """Returns {vendor_name_lower: country} from vendor_maintain table."""
    try:
        vdf = DBManager.read_table("vendor_maintain")
        if not vdf.empty and 'Vendor Name' in vdf.columns and 'Country' in vdf.columns:
            return {
                str(v).strip().lower(): str(c).strip()
                for v, c in zip(vdf['Vendor Name'], vdf['Country'])
                if str(v).strip()
            }
    except:
        pass
    return {}


# ── UPDATED: Partial data lookup helper (gen_pallet_id → invoice/grn/vendor) ──

def get_partial_lookup_maps():
    """
    Returns three dicts keyed by gen_pallet_id (lowercase stripped):
      - invoice_map:  {gen_pallet_id: invoice_number}
      - grn_map:      {gen_pallet_id: grn_number}
      - vendor_map:   {pallet: vendor_name}  (also keyed by gen_pallet_id)
    And two dicts keyed by original pallet:
      - pallet_invoice_map: {pallet: invoice_number}
      - pallet_grn_map:     {pallet: grn_number}
    """
    invoice_map = {}
    grn_map = {}
    vendor_map = {}
    pallet_invoice_map = {}
    pallet_grn_map = {}
    try:
        part_df = DBManager.read_table("master_partial_data")
        if not part_df.empty:
            for _, r in part_df.iterrows():
                pallet_key   = str(r.get('Pallet', '')).strip()
                gen_pallet   = str(r.get('Gen Pallet ID', '')).strip()
                inv_num      = str(r.get('Invoice Number', '')).strip()
                grn_num      = str(r.get('Grn Number', '')).strip()
                vnd_name     = str(r.get('Vendor Name', '')).strip()

                # keyed by gen_pallet_id
                if gen_pallet and gen_pallet not in ('', 'nan', 'None'):
                    if inv_num and inv_num not in ('', 'nan', 'None'):
                        invoice_map[gen_pallet] = inv_num
                    if grn_num and grn_num not in ('', 'nan', 'None'):
                        grn_map[gen_pallet] = grn_num
                    if vnd_name and vnd_name not in ('', 'nan', 'None'):
                        vendor_map[gen_pallet] = vnd_name

                # keyed by original pallet
                if pallet_key and pallet_key not in ('', 'nan', 'None'):
                    if inv_num and inv_num not in ('', 'nan', 'None'):
                        pallet_invoice_map[pallet_key] = inv_num
                    if grn_num and grn_num not in ('', 'nan', 'None'):
                        pallet_grn_map[pallet_key] = grn_num
                    if vnd_name and vnd_name not in ('', 'nan', 'None'):
                        vendor_map[pallet_key] = vnd_name
    except:
        pass
    return invoice_map, grn_map, vendor_map, pallet_invoice_map, pallet_grn_map


# ── 2. App Header (Login REMOVED) ──────────────────────────────────────────────

def app_header():
    """Login අයින් කළා — direct app access. Sidebar branding පමණක් render කරයි."""
    st.sidebar.markdown("""
    <div style="text-align:center; padding:12px 0 14px 0; border-bottom:1px solid #eee; margin-bottom:8px;">
        <div style="font-family:'Georgia',serif; font-size:14px; font-weight:800; letter-spacing:3px; color:#1a1a1a;">HELEN KAMINSKI</div>
        <div style="font-size:9px; letter-spacing:2px; color:#999; margin-top:2px;">PICK MANAGEMENT</div>
    </div>
    """, unsafe_allow_html=True)
    return True


# ── 3. Inventory Logic ─────────────────────────────────────────────────────────

def get_damage_pallets():
    try:
        dmg_df = DBManager.read_table("damage_items")
        if not dmg_df.empty and 'Pallet' in dmg_df.columns and 'Actual Qty' in dmg_df.columns:
            dmg_df['Actual Qty'] = pd.to_numeric(dmg_df['Actual Qty'], errors='coerce').fillna(0)
            dmg_summary = dmg_df.groupby('Pallet')['Actual Qty'].sum().reset_index()
            dmg_summary.columns = ['Pallet', 'Damage_Qty']
            return dmg_summary
    except:
        pass
    return pd.DataFrame(columns=['Pallet', 'Damage_Qty'])


def _pick_id_is_free(v) -> bool:
    """Pick Id = 0 (හෝ හිස්) → pick කරන්න පුළුවන්. 0 නොවන Pick Id → Körber එකේ pick වෙලා."""
    s_ = sv(v).strip()
    if s_ == '':
        return True
    try:
        return float(s_) == 0
    except (ValueError, TypeError):
        return False


def reconcile_inventory(inv_df, stats=None):
    """Pick කරන්න පුළුවන් stock එක පමණක් ඉතුරු කරයි:
      RULE 1 — Pick Id = 0 rows පමණයි (Pick Id ≠ 0 → Körber එකේ දැනටමත් pick වෙලා).
      RULE 2 — System එකෙන් pick කළ Pallet + Actual Qty එක Pick Id 0 වුනත් ගන්න බෑ:
               • master_pick_data qty එක pallet එකෙන් අඩු කරයි (කලින් වගේම).
               • 🐛 FIX: System partial pick එකකින් හැදුනු Gen Pallet ID (…-P0013) එක Körber
                 එකේ split වෙලා inventory එකේ තියෙනවා නම් — ඒ Gen Pallet එකේ qty එක අඩු කරයි,
                 original pallet එකෙන් ආයෙත් අඩු කරන්නේ නෑ (Körber එකේ original එකේ දැනටමත්
                 balance එක විතරයි). කලින් gen pallet එක සම්පූර්ණයෙන් ආයෙත් pick වෙන්න පුළුවන් වුනා.
      RULE 3 — Damage pallets ඉවත් කරයි."""
    if stats is None:
        stats = {}
    inv_df = inv_df.copy()
    inv_df.columns = [str(c).strip() for c in inv_df.columns]
    inv_col_lower = {str(c).strip().lower(): str(c).strip() for c in inv_df.columns}

    pallet_col = inv_col_lower.get('pallet', 'Pallet')
    actual_col = inv_col_lower.get('actual qty', 'Actual Qty')
    if actual_col not in inv_df.columns:
        actual_col = next((c for c in inv_df.columns if 'actual' in c.lower()), actual_col)
    pick_id_col = inv_col_lower.get('pick id') or inv_col_lower.get('pickid')

    inv_df[actual_col] = pd.to_numeric(inv_df[actual_col], errors='coerce').fillna(0)
    inv_df['_pallet_key'] = inv_df[pallet_col].astype(str).str.strip()

    # ── RULE 1: Pick Id ≠ 0 → exclude ──
    stats['pick_id_excluded'] = []
    if pick_id_col and pick_id_col in inv_df.columns:
        free = inv_df[pick_id_col].map(_pick_id_is_free)
        stats['pick_id_excluded'] = inv_df.loc[~free, '_pallet_key'].tolist()
        stats['pick_id_excluded_qty'] = float(inv_df.loc[~free, actual_col].sum())
        inv_df = inv_df[free].reset_index(drop=True)

    # ── RULE 2: System picks ──
    stats['gen_excluded'] = {}
    stats['system_picked'] = {}
    try:
        pick_history = DBManager.read_table("master_pick_data")
        part_hist = DBManager.read_table("master_partial_data")
        inv_pallets = set(inv_df['_pallet_key'])

        def _q(v):
            n = pd.to_numeric(sv(v).replace(',', ''), errors='coerce')
            return round(float(n), 6) if pd.notna(n) else 0.0

        # Körber එකේ split වුනු system partials: gen pallet inventory එකේ තියෙනවා
        split_keys, gen_picked = {}, {}
        if not part_hist.empty and {'Pallet', 'Gen Pallet ID', 'Partial Qty'}.issubset(part_hist.columns):
            for _, r in part_hist.iterrows():
                pal, gen = sv(r['Pallet']).strip(), sv(r['Gen Pallet ID']).strip()
                if gen and pal and gen != pal and gen in inv_pallets:
                    pq = _q(r['Partial Qty'])
                    gen_picked[gen] = gen_picked.get(gen, 0) + pq
                    k = (pal, sv(r.get('Load ID', '')).strip().upper(), pq)
                    split_keys[k] = split_keys.get(k, 0) + 1

        picked = {}
        if not pick_history.empty and 'Actual Qty' in pick_history.columns and 'Pallet' in pick_history.columns:
            lcol = 'Generated Load ID' if 'Generated Load ID' in pick_history.columns else None
            for _, r in pick_history.iterrows():
                pal = sv(r['Pallet']).strip()
                q = _q(r['Actual Qty'])
                if not pal or q <= 0:
                    continue
                k = (pal, sv(r[lcol]).strip().upper() if lcol else '', q)
                if split_keys.get(k, 0) > 0:          # gen pallet එකෙන් අඩු කරයි, original එකෙන් නෑ
                    split_keys[k] -= 1
                    continue
                picked[pal] = picked.get(pal, 0) + q

        for gen, q in gen_picked.items():
            picked[gen] = picked.get(gen, 0) + q
        stats['gen_excluded'] = gen_picked
        stats['system_picked'] = {p: q for p, q in picked.items() if p in inv_pallets}

        if picked:
            inv_df[actual_col] = (inv_df[actual_col] - inv_df['_pallet_key'].map(picked).fillna(0)).clip(lower=0)
    except Exception as e:
        st.warning(f"Inventory Reconcile Error: {e}")

    try:
        dmg_summary = get_damage_pallets()
        if not dmg_summary.empty:
            damage_pallet_set = set(dmg_summary['Pallet'].astype(str).str.strip().tolist())
            inv_df = inv_df[~inv_df['_pallet_key'].isin(damage_pallet_set)].reset_index(drop=True)
    except Exception as e:
        st.warning(f"Damage Exclude Error: {e}")

    inv_df = inv_df.drop(columns=['_pallet_key'], errors='ignore')
    inv_df[actual_col] = pd.to_numeric(inv_df[actual_col], errors='coerce').fillna(0)
    inv_df = inv_df[inv_df[actual_col] > 0].reset_index(drop=True)
    return inv_df


# ══════════════════════════════════════════════════════════════════════════════
# Customer Requirement format — අලුත් (Req.xlsx) සහ පරණ format දෙකම support කරයි.
#   අලුත් format columns:
#     Product UPC | Prod Code | Prod Name | Clr Name | SKU Size | Cust Code |
#     Cust Name | SO Cust Order Number | Country Name | SO SKU Linked Qty | Shipent Mode
#   ඇතුලේ logic එක පරණ canonical නම් වලින්ම වැඩ කරයි (SO Number, PICK QTY ...).
# ══════════════════════════════════════════════════════════════════════════════
REQ_TEMPLATE_COLS = ['Product UPC', 'Prod Code', 'Prod Name', 'Clr Name', 'SKU Size',
                     'Cust Code', 'Cust Name', 'SO Cust Order Number', 'SO Number',
                     'Country Name', 'SO SKU Linked Qty', 'Shipent Mode']

# canonical (logic එක use කරන නම) → file එකේ තිබිය හැකි නම් (පළමුව ගැලපෙන එක ගනී)
REQ_COLUMN_ALIASES = {
    # SO Number column එක තියෙනවා නම් එයම (Load ID = SO-<SO Number>-...) — පරණ විදිහටම.
    # නැත්නම් පමණක් SO Cust Order Number fallback එකක් ලෙස.
    'SO Number':            ['SO Number', 'SO No', 'Sales Order',
                             'SO Cust Order Number', 'Cust Order Number'],
    'Country Name':         ['Country Name', 'Country', 'Destination Country'],
    'SHIP MODE: (SEA/AIR)': ['Shipent Mode', 'Shipment Mode', 'SHIP MODE: (SEA/AIR)',
                             'Ship Mode', 'Shipping Mode'],
    'Product UPC':          ['Product UPC', 'UPC', 'Barcode'],
    'PICK QTY':             ['SO SKU Linked Qty', 'PICK QTY', 'Pick Quantity', 'Order Qty', 'Qty'],
}
# Logic එකට අවශ්‍ය නැති, නමුත් Summary / Excel එකේ පෙන්වන info columns
REQ_INFO_COLS = ['Prod Code', 'Prod Name', 'Clr Name', 'SKU Size', 'Cust Code', 'Cust Name',
                 'SO Cust Order Number']


def _norm_col_key(name) -> str:
    """'SHIP MODE: (SEA/AIR)' → 'shipmodeseaair' — case/space/punctuation ignore."""
    return re.sub(r'[^a-z0-9]', '', str(name).lower())


def resolve_req_columns(df: pd.DataFrame):
    """File එකේ columns → canonical නම්. Returns (rename_map, found_map, missing_list)."""
    norm_to_actual = {}
    for c in df.columns:
        norm_to_actual.setdefault(_norm_col_key(c), c)
    rename_map, found, missing = {}, {}, []
    for canon, aliases in REQ_COLUMN_ALIASES.items():
        hit = next((norm_to_actual[_norm_col_key(a)] for a in aliases
                    if _norm_col_key(a) in norm_to_actual), None)
        if hit is None:
            missing.append(canon)
        else:
            found[canon] = hit
            if hit != canon:
                rename_map[hit] = canon
    for info in REQ_INFO_COLS:
        hit = norm_to_actual.get(_norm_col_key(info))
        if hit is not None and hit != info and hit not in rename_map:
            rename_map[hit] = info
    return rename_map, found, missing


def build_req_template() -> bytes:
    """අලුත් Customer Requirement format එකේ හිස් template එක (+ example row)."""
    ex = pd.DataFrame([{
        'Product UPC': '657001381999', 'Prod Code': 'HAT53298', 'Prod Name': 'Example Hat',
        'Clr Name': 'Natural/White', 'SKU Size': 'OS', 'Cust Code': 'TRN2',
        'Cust Name': 'HK Colombo > Main HK', 'SO Cust Order Number': 'SS27 RTL CMB',
        'SO Number': '27435', 'Country Name': 'Australia', 'SO SKU Linked Qty': 10, 'Shipent Mode': 'PBC',
    }], columns=REQ_TEMPLATE_COLS)
    out = io.BytesIO()
    with pd.ExcelWriter(out, engine='xlsxwriter') as w:
        ex.to_excel(w, sheet_name='Sheet1', index=False)
        ws = w.sheets['Sheet1']
        hdr = w.book.add_format({'bold': True, 'bg_color': '#1A1A1A', 'font_color': '#FFFFFF', 'border': 1})
        txt = w.book.add_format({'num_format': '@'})
        for ci, c in enumerate(REQ_TEMPLATE_COLS):
            ws.write(0, ci, c, hdr)
            ws.set_column(ci, ci, 22, txt if c == 'Product UPC' else None)
        ws.write_string(1, 0, '657001381999')
        ws.freeze_panes(1, 0)
    return out.getvalue()


# ══════════════════════════════════════════════════════════════════════════════
# FIFO Date parsing — Körber export එකේ "16/09/2026" සහ "22/11/2023 15:10:26"
# දෙවර්ගයම (day-first) එනවා. 01/01/1900 = හිස් date (WMS default) ලෙස සලකයි.
# Parse නොවන / හිස් dates FIFO order එකේ අන්තිමට යයි.
# ══════════════════════════════════════════════════════════════════════════════
# ── Load ID Ship Mode prefix: PBC → P, AIR → A, SEA → S (වෙනත් ඒවා → මුල් අකුරු 3) ──
SHIP_MODE_PREFIX = {'PBC': 'P', 'AIR': 'A', 'SEA': 'S'}

PICK_STRATEGIES = {
    'FIFO': '📅 FIFO — පරණම Fifo Date එක මුලින් (Recommended)',
    'LEGACY': '📦 Largest Qty First — පරණ ක්‍රමය (Fifo Date නොසලකයි)',
}
FIFO_TIE_BREAKERS = {
    'qty_desc': 'Actual Qty වැඩිම pallet එක මුලින් (පරණ ක්‍රමය)',
    'qty_asc':  'Actual Qty අඩුම pallet එක මුලින් (කැබලි pallets ඉක්මනින් හිස් වේ)',
    'location': 'Location Id අනුව (A→Z, picker walk path)',
    'pallet':   'Pallet අංකය අනුව (A→Z)',
}


SUMMARY_EXTRA_COLS = REQ_INFO_COLS + ['FIFO Dates Picked']


def parse_fifo_dates(series: pd.Series) -> pd.Series:
    if series is None:
        return pd.Series(dtype='datetime64[ns]')
    s = series.copy()
    out = pd.Series(pd.NaT, index=s.index, dtype='datetime64[ns]')
    # 1) already datetime objects (Excel date cells)
    is_dt = s.map(lambda v: isinstance(v, (datetime, pd.Timestamp)))
    if is_dt.any():
        out[is_dt] = pd.to_datetime(s[is_dt], errors='coerce')
    rest = ~is_dt
    if rest.any():
        txt = s[rest].map(sv).str.strip()
        parsed = pd.Series(pd.NaT, index=txt.index, dtype='datetime64[ns]')
        for fmt in ('%d/%m/%Y %H:%M:%S', '%d/%m/%Y %H:%M', '%d/%m/%Y',
                    '%Y-%m-%d %H:%M:%S', '%Y-%m-%d', '%d-%m-%Y', '%d.%m.%Y'):
            todo = parsed.isna() & (txt != '')
            if not todo.any():
                break
            parsed[todo] = pd.to_datetime(txt[todo], format=fmt, errors='coerce')
        # 2) Excel serial numbers (e.g. 46281)
        todo = parsed.isna() & txt.str.fullmatch(r'\d{5}(\.\d+)?')
        if todo.any():
            parsed[todo] = pd.to_datetime(pd.to_numeric(txt[todo]), unit='D', origin='1899-12-30',
                                          errors='coerce')
        out[rest] = parsed
    # 01/01/1900 වගේ placeholder dates → හිස්
    out[out.dt.year <= 1900] = pd.NaT
    return out


def process_picking(inv_df, req_df, batch_id, inv_original=None,
                    pick_strategy='FIFO', tie_breaker='qty_desc', fifo_use_time=False):
    pick_rows, partial_rows, summary = [], [], []

    inv_df = inv_df.copy()
    inv_df.columns = [str(c).strip() for c in inv_df.columns]
    inv_col_map = {str(c).strip().lower(): str(c).strip() for c in inv_df.columns}

    supplier_col      = next((inv_col_map[k] for k in inv_col_map if k == 'supplier'), None)
    pick_id_col       = next((inv_col_map[k] for k in inv_col_map if k in ('pick id', 'pickid')), None)
    pallet_col        = next((inv_col_map[k] for k in inv_col_map if k == 'pallet'), 'Pallet')
    vendor_name_col   = next((inv_col_map[k] for k in inv_col_map if k == 'vendor name'), None)
    invoice_number_col = next((inv_col_map[k] for k in inv_col_map if k == 'invoice number'), None)
    grn_number_col    = next((inv_col_map[k] for k in inv_col_map if k == 'grn number'), None)

    temp_inv = inv_df.copy()
    actual_qty_col = next((inv_col_map[k] for k in inv_col_map if k == 'actual qty'), 'Actual Qty')
    temp_inv[actual_qty_col] = pd.to_numeric(temp_inv[actual_qty_col], errors='coerce').fillna(0)
    temp_inv = temp_inv[temp_inv[actual_qty_col] > 0].reset_index(drop=True)

    # ── FIFO: Fifo Date parse කර helper columns (report එකට යන්නේ නෑ) ──
    fifo_col     = inv_col_map.get('fifo date')
    location_col = inv_col_map.get('location id')
    temp_inv['__fifo_dt'] = (parse_fifo_dates(temp_inv[fifo_col]) if fifo_col and fifo_col in temp_inv.columns
                             else pd.Series(pd.NaT, index=temp_inv.index, dtype='datetime64[ns]'))
    if not fifo_use_time:
        # Date only — එකම දවසේ pallets tie-breaker option එකෙන් order වේ
        temp_inv['__fifo_dt'] = temp_inv['__fifo_dt'].dt.normalize()
    temp_inv['__row_order'] = range(len(temp_inv))

    def _order_stock(stock_df):
        """Pick order — FIFO (පරණම Fifo Date මුලින්) + tie-breaker, නැත්නම් පරණ ක්‍රමය."""
        if stock_df.empty:
            return stock_df
        if pick_strategy != 'FIFO':
            return stock_df.sort_values(by=actual_qty_col, ascending=False)
        keys, asc = ['__fifo_dt'], [True]
        if tie_breaker == 'qty_asc':
            keys.append(actual_qty_col); asc.append(True)
        elif tie_breaker == 'location' and location_col and location_col in stock_df.columns:
            stock_df = stock_df.assign(__loc=stock_df[location_col].map(sv))
            keys.append('__loc'); asc.append(True)
        elif tie_breaker == 'pallet':
            stock_df = stock_df.assign(__pal=stock_df[pallet_col].map(sv))
            keys.append('__pal'); asc.append(True)
        else:  # qty_desc
            keys.append(actual_qty_col); asc.append(False)
        keys.append('__row_order'); asc.append(True)
        return stock_df.sort_values(by=keys, ascending=asc, na_position='last', kind='mergesort')

    orig_qty_map = {}
    if inv_original is not None:
        inv_orig_norm = inv_original.copy()
        inv_orig_norm.columns = [str(c).strip() for c in inv_orig_norm.columns]
        orig_col_map = {str(c).strip().lower(): str(c).strip() for c in inv_orig_norm.columns}
        orig_pallet_col = orig_col_map.get('pallet', 'Pallet')
        orig_actual_col = orig_col_map.get('actual qty', 'Actual Qty')
        if orig_pallet_col in inv_orig_norm.columns and orig_actual_col in inv_orig_norm.columns:
            inv_orig_norm[orig_actual_col] = pd.to_numeric(inv_orig_norm[orig_actual_col], errors='coerce').fillna(0)
            orig_qty_map = dict(zip(
                inv_orig_norm[orig_pallet_col].astype(str).str.strip(),
                inv_orig_norm[orig_actual_col].astype(float)
            ))

    if supplier_col and supplier_col in temp_inv.columns:
        def normalize_supplier(val):
            try:
                f = float(val)
                if f == int(f):
                    return str(int(f))
                return str(f)
            except (ValueError, TypeError):
                return str(val).strip()
        temp_inv[supplier_col] = temp_inv[supplier_col].apply(normalize_supplier)

    # ══════════════════════════════════════════════════════════════════════════
    # Gen Pallet ID generator
    #   RULE 1: උපරිම දිග characters 22 (WMS limit) — වැඩි නම් base එක truncate වේ.
    #   RULE 2: Duplicate බැහැ — master_partial_data + old_history + දැන් upload කළ
    #           inventory එකේ real pallets සියල්ලට එරෙහිව check කරයි.
    # ══════════════════════════════════════════════════════════════════════════
    MAX_GEN_PALLET_LEN = 22

    def _clean_id(v):
        return re.sub(r'\s+', '', str(v).strip())

    existing_gen_pallet_ids = set()

    def _collect_ids(df, *col_names):
        if df is None or df.empty:
            return
        for c in col_names:
            if c in df.columns:
                existing_gen_pallet_ids.update(
                    df[c].dropna().astype(str).map(_clean_id).tolist()
                )

    try:
        _collect_ids(DBManager.read_table("master_partial_data"), 'Gen Pallet ID', 'Pallet')
    except:
        pass
    # ── UPDATED: old_history read එකේ column rename map එකක් නැති නිසා raw db name
    #    ('gen_pallet_id') එකත් check කරයි — කලින් මෙය miss වී duplicate විය හැකි විය. ──
    try:
        _collect_ids(DBManager.read_table("old_history"),
                     'Gen Pallet ID', 'gen_pallet_id', 'Pallet', 'pallet')
    except:
        pass
    # ── දැන් upload කළ inventory එකේ pallets — gen id එකක් real pallet එකකට සමාන නොවිය යුතුය ──
    try:
        if pallet_col in inv_df.columns:
            existing_gen_pallet_ids.update(
                inv_df[pallet_col].dropna().astype(str).map(_clean_id).tolist()
            )
    except:
        pass
    existing_gen_pallet_ids.discard('')

    gen_pallet_counter = [0]
    _gen_suffix_pat = re.compile(r'^(.+)-P\d{1,6}$')

    def make_unique_gen_pallet_id(pallet):
        base = _clean_id(pallet)
        # pallet එකම දැනටමත් gen id එකක් නම් (…-P0004), root එකෙන් අලුත් එකක් හදයි
        m = _gen_suffix_pat.match(base)
        root = m.group(1) if m else base
        if not root:
            root = 'PAL'
        while True:
            gen_pallet_counter[0] += 1
            suffix = f"-P{gen_pallet_counter[0]:04d}"          # 9999 ට වැඩි වුවත් ගැලපේ
            avail  = MAX_GEN_PALLET_LEN - len(suffix)
            candidate = (root[:avail] if len(root) > avail else root) + suffix
            if len(candidate) <= MAX_GEN_PALLET_LEN and candidate not in existing_gen_pallet_ids:
                existing_gen_pallet_ids.add(candidate)
                return candidate


    def get_inv_val(item, master_header):
        key = str(master_header).strip().lower()
        if master_header in item.index:
            return item[master_header]
        orig = inv_col_map.get(key)
        if orig and orig in item.index:
            return item[orig]
        return ''

    for lid in req_df['Generated Load ID'].dropna().unique():
        current_reqs = req_df[req_df['Generated Load ID'] == lid]
        if current_reqs.empty:
            continue
        so_num    = str(current_reqs['SO Number'].iloc[0])
        ship_mode = str(current_reqs['SHIP MODE: (SEA/AIR)'].iloc[0]) if 'SHIP MODE: (SEA/AIR)' in current_reqs.columns else ""

        for _, req in current_reqs.iterrows():
            raw_upc = req['Product UPC']
            try:
                f_upc = float(raw_upc)
                upc = str(int(f_upc)) if f_upc == int(f_upc) else str(f_upc)
            except (ValueError, TypeError):
                upc = str(raw_upc).strip()

            # 🐛 FIX: float() එකෙන් කෙලින්ම convert කරද්දී PICK QTY එකේ "1,200"
            # වගේ අගයක් තිබුනොත් ValueError එකෙන් මුළු batch එකම crash වුනා.
            requested_qty = pd.to_numeric(str(req['PICK QTY']).replace(',', '').strip(),
                                          errors='coerce')
            requested_qty = 0.0 if pd.isna(requested_qty) else float(requested_qty)
            needed  = requested_qty
            country = req['Country Name']

            if supplier_col and supplier_col in temp_inv.columns:
                stock = temp_inv[
                    (temp_inv[supplier_col].astype(str).str.strip() == upc) &
                    (temp_inv[actual_qty_col] > 0)
                ]
                stock = _order_stock(stock)
            else:
                stock = pd.DataFrame()

            picked_qty = 0
            fifo_used  = []

            for idx, item in stock.iterrows():
                if needed <= 0:
                    break
                current_avail = float(temp_inv.at[idx, actual_qty_col])
                if current_avail <= 0:
                    continue
                take = min(current_avail, needed)
                if take > 0:
                    p_row = {}
                    for header in MASTER_PICK_HEADERS:
                        p_row[header] = get_inv_val(item, header)

                    # ── Vendor Name from inventory ──
                    vendor_name_val = ''
                    if vendor_name_col and vendor_name_col in item.index:
                        vendor_name_val = str(item[vendor_name_col]).strip()
                    p_row['Vendor Name'] = vendor_name_val

                    # ── Invoice Number from inventory ──
                    invoice_number_val = ''
                    if invoice_number_col and invoice_number_col in item.index:
                        invoice_number_val = str(item[invoice_number_col]).strip()

                    # ── GRN Number from inventory ──
                    grn_number_val = ''
                    if grn_number_col and grn_number_col in item.index:
                        grn_number_val = str(item[grn_number_col]).strip()

                    p_row['Actual Qty']         = take
                    p_row['Pick Quantity']      = take
                    p_row['Pick Id']            = str(item[pick_id_col]) if pick_id_col and pick_id_col in item.index else ''
                    p_row['Supplier']           = str(item[supplier_col]) if supplier_col and supplier_col in item.index else upc
                    p_row['Batch ID']           = batch_id
                    p_row['SO Number']          = so_num
                    p_row['Generated Load ID']  = lid
                    p_row['Country Name']       = country
                    p_row['Remark']             = ''
                    p_row['Order Type']         = 'Sample Orders'
                    p_row['Order Number']       = lid
                    p_row['Store Order Number'] = lid
                    p_row['Customer Po Number'] = f"{country}-{lid}"
                    p_row['Load Id']            = lid

                    pick_rows.append(p_row)

                    # 🐛 FIX: orig_qty_map එකේ keys .str.strip() කරලා තිබුනත් මෙතන
                    # str() විතරයි කළේ — pallet එකේ ඉස්සරහින්/පස්සෙන් space එකක්
                    # තිබුනොත් lookup එක miss වෙලා, balance pick එක partial data
                    # එකට වැටුනේ නෑ. දැන් දෙපැත්තම strip කරයි.
                    pallet_val = str(item[pallet_col]).strip() if pallet_col in item.index else ''
                    orig_qty   = orig_qty_map.get(pallet_val, current_avail)

                    # ══════════════════════════════════════════════════════════
                    # NEW RULE — Gen Pallet ID කවදාද හදන්නේ?
                    #   remaining_after > 0  → pallet එකේ balance එකක් ඉතුරු වේ
                    #                          ⇒ Gen Pallet ID හදයි (split).
                    #   remaining_after == 0 → ඉතුරු balance එකත් මේ pick එකෙන්
                    #                          ඉවර වේ ⇒ Gen Pallet ID නොහදා
                    #                          Pallet එකෙන්ම යවයි.
                    #   (කලින් batch එකකදී split වී තිබුණත් — take < orig_qty —
                    #    balance එක ඉවර නම් අලුත් Gen ID එකක් නොහදයි.)
                    # ══════════════════════════════════════════════════════════
                    remaining_after = round(current_avail - take, 6)
                    is_partial      = remaining_after > 0                       # split → Gen ID
                    is_balance_pick = (remaining_after <= 0) and (take < orig_qty)  # ඉතුරු balance එක

                    if is_partial or is_balance_pick:
                        def _get(col_name):
                            c = inv_col_map.get(col_name.lower())
                            return str(item[c]) if c and c in item.index else ''

                        if is_partial:
                            gen_pallet_id = make_unique_gen_pallet_id(pallet_val)
                            pick_rows[-1]['Remark']        = 'Partial'
                            pick_rows[-1]['Gen Pallet ID'] = gen_pallet_id
                        else:
                            # ── Balance pick: අලුත් ID එකක් නැත, Pallet එකම යොදයි ──
                            gen_pallet_id = pallet_val
                            pick_rows[-1]['Remark']        = 'Balance'
                            pick_rows[-1]['Gen Pallet ID'] = ''

                        partial_rows.append({
                            'Batch ID':           batch_id,
                            'SO Number':          so_num,
                            'Pallet':             pallet_val,
                            'Supplier':           p_row['Supplier'],
                            'Load ID':            lid,
                            'Country Name':       country,
                            'Actual Qty':         orig_qty,
                            'Partial Qty':        take,
                            'Gen Pallet ID':      gen_pallet_id,
                            'Balance Qty':        remaining_after,
                            'Location Id':        _get('location id'),
                            'Lot Number':         _get('lot number'),
                            'Color':              _get('color'),
                            'Size':               _get('size'),
                            'Style':              _get('style'),
                            'Customer Po Number': _get('customer po number'),
                            'Vendor Name':        vendor_name_val,
                            # ── UPDATED: Invoice Number + Grn Number saved ──
                            'Invoice Number':     invoice_number_val,
                            'Grn Number':         grn_number_val,
                        })
                    else:
                        pick_rows[-1]['Gen Pallet ID'] = ''

                    temp_inv.at[idx, actual_qty_col] -= take
                    needed     -= take
                    picked_qty += take
                    _fd = item.get('__fifo_dt')
                    _fd = _fd.strftime('%d/%m/%Y') if pd.notna(_fd) else 'No Date'
                    if _fd not in fifo_used:
                        fifo_used.append(_fd)

            variance = requested_qty - picked_qty
            summary.append({
                'Batch ID': batch_id, 'SO Number': so_num, 'Load ID': lid,
                'UPC': upc, 'Country': country, 'Ship Mode': ship_mode,
                'Requested': requested_qty, 'Picked': picked_qty,
                'Variance': variance,
                # 🐛 FIX: float subtraction එකෙන් 1e-13 වගේ ඉතුරුවක් එන්න පුළුවන් —
                # `variance == 0` කියන exact check එකෙන් fully picked line එකක්
                # වැරදියට "Shortage" ලෙස පෙන්නුවා.
                'Status': 'Fully Picked' if abs(variance) < 1e-9 else 'Shortage',
                # ── Display/Excel පමණයි (DB එකට save වෙන්නේ නෑ — SUMMARY_EXTRA_COLS) ──
                **{c: sv(req.get(c, '')) for c in REQ_INFO_COLS},
                'FIFO Dates Picked': ', '.join(fifo_used),
            })

    PICK_REPORT_COLS = MASTER_PICK_HEADERS + ['Gen Pallet ID']
    if pick_rows:
        pick_df = pd.DataFrame(pick_rows, columns=PICK_REPORT_COLS)
        pick_df['Actual Qty'] = pd.to_numeric(pick_df['Actual Qty'], errors='coerce').fillna(0)
        pick_df = pick_df[pick_df['Actual Qty'] > 0].reset_index(drop=True)
    else:
        pick_df = pd.DataFrame(columns=PICK_REPORT_COLS)

    return pick_df, pd.DataFrame(partial_rows), pd.DataFrame(summary)


# ══════════════════════════════════════════════════════════════════════════════
# 📦 PACKING LIST + REF  (HKEFLPL Master.xlsm + HKREF Master.xlsm macros → Python)
#   HKEFLPL : FormatInventoryFile → SelectionSheet (slicers) → FilterAndSaveInventory
#             → RenameAndCompareFiles → GeneratePLReport → ProcessInventoryAndPL
#   HKREF   : ProcessExcelFiles → CopyDataWithMapping → VlookupAndFormatData
# ══════════════════════════════════════════════════════════════════════════════
PL_HEADERS = ['CTN No', 'NO OF CTNs', 'UOM', 'Ref No.', 'Item', 'SL OR NON SL', 'Order Ref.',
              'Composition', 'SO Cust Order Number', 'Customer', 'SKU BARCODE', 'Prod Code',
              'SO & PO', 'Season', 'Article No', 'Description', 'SIZE', 'QTY', 'UOM',
              'Net WT in Kgs', 'GROSS WT in Kgs', 'Item Id', 'Vendor Name']
PL_COL_WIDTHS = [6.9, 10.9, 4.9, 17.8, 4.5, 12.1, 9.0, 37.6, 19.4, 24.3, 12.9, 9.2,
                 7.5, 6.7, 25.8, 10.2, 4.2, 4.1, 4.9, 11.6, 14.5, 42.1, 26.9]

REF_HEADERS = ['NO OF CTNs', 'Ref No.', 'Item', 'SL OR NON SL', 'Composition', 'Prod Code',
               'Client SO Line', 'Customer Reference No.', 'QTY', 'Net WT in Kgs',
               'GROSS WT in Kgs', 'Dimensions (cm)', None, None, 'Volume ']
REF_COL_WIDTHS = [7.9, 16.0, 16.1, 9.1, 98.1, 7.2, 9.2, 15.5, 8.6, 8.6, 10.8, 6.0, 6.0, 6.0, 7.0]
REF_HDR_FILL, REF_DATA_FILL, REF_TOTAL_FILL = '#404040', '#F6C6AD', '#46B1E1'

# Load ID තිබිය හැකි inventory columns (macro: Column C = "Cust Po Number")
PL_LOAD_COLS = ['Generated Load ID', 'Cust Po Number', 'Customer Po Number', 'Load Id', 'Order Number',
                'Store Order Number']


def _blank(v) -> bool:
    return sv(v) == ''


def _num(v, default=None):
    if _blank(v):
        return default
    try:
        return float(str(v).replace(',', '').strip())
    except (ValueError, TypeError):
        return default


def _int_if_whole(v):
    """657001360581.0 → 657001360581 ; '8173' → 8173 ; text එලෙසම."""
    f = _num(v)
    if f is None:
        return None if _blank(v) else v
    return int(f) if f == int(f) else f


def _key(v) -> str:
    """Lookup key — '2017200286', 2017200286, 2017200286.0 සියල්ල එකම key."""
    s = sv(v).strip()
    try:
        f = float(s)
        if f == int(f) and 'e' not in s.lower():
            return str(int(f))
    except (ValueError, TypeError):
        pass
    return s.upper()


def read_sheet_with_header(file, must_have, max_scan=20, inventory=False, sheet_name=0):
    """Header row එක auto-detect කර DataFrame එක ගනී (macro: 'Rows(1).Delete' / 'Rows(1:7).Delete').
    must_have = header row එකේ තිබිය යුතු column නම් (case/space ignore)."""
    file.seek(0)
    name = file.name.lower()
    if name.endswith('.csv'):
        raw = pd.read_csv(file, header=None, dtype=object, keep_default_na=False)
    else:
        raw = pd.read_excel(file, header=None, dtype=object, keep_default_na=False, sheet_name=sheet_name)
    file.seek(0)
    need = {_norm_col_key(m) for m in must_have}
    hdr_idx = None
    for i in range(min(max_scan, len(raw))):
        row_keys = {_norm_col_key(v) for v in raw.iloc[i].tolist() if not _blank(v)}
        if need.issubset(row_keys):
            hdr_idx = i
            break
    if hdr_idx is None:
        return None
    cols, seen = [], {}
    for v in raw.iloc[hdr_idx].tolist():
        c = sv(v).strip() or f"_col{len(cols)}"
        if c in seen:
            seen[c] += 1
            c = f"{c}.{seen[c]}"
        else:
            seen[c] = 0
        cols.append(c)
    df = raw.iloc[hdr_idx + 1:].copy()
    df.columns = cols
    df = df[~df.apply(lambda r: all(_blank(x) for x in r), axis=1)].reset_index(drop=True)
    return df


def _col(df, name):
    """Header name එකෙන් column එක (case/space/punctuation ignore)."""
    k = _norm_col_key(name)
    for c in df.columns:
        if _norm_col_key(c) == k:
            return c
    return None


def extract_load_ids(inv_df) -> list:
    """Inventory එකේ Cust Po Number වගේ columns වලින් Load IDs (SO-....) ලැයිස්තුව."""
    found = []
    for c in PL_LOAD_COLS:
        col = _col(inv_df, c)
        if not col:
            continue
        for v in inv_df[col].dropna().map(sv).str.strip().unique():
            if not v:
                continue
            m = re.search(r'(SO-.+)$', v, flags=re.IGNORECASE)
            lid = m.group(1) if m else v
            if lid not in found:
                found.append(lid)
    return sorted(found)


def _load_match_mask(inv_df, load_ids):
    """Macro: AutoFilter Criteria '*<LoadID>*'. 🐛 FIX: 'SO-23359-1' එක 'SO-23359-11' එකටත්
    match වුනා — දැන් ID එකේ දෙපැත්තේ අකුරක්/ඉලක්කමක් තිබුනොත් match නොවේ."""
    mask = pd.Series(False, index=inv_df.index)
    pats = [re.compile(r'(?<![A-Za-z0-9])' + re.escape(l.strip()) + r'(?![A-Za-z0-9])', re.IGNORECASE)
            for l in load_ids if l.strip()]
    if not pats:
        return mask
    for c in PL_LOAD_COLS:
        col = _col(inv_df, c)
        if not col:
            continue
        vals = inv_df[col].map(sv)
        mask |= vals.map(lambda s: any(p.search(s) for p in pats))
    return mask


@st.cache_data(show_spinner=False, max_entries=8)
def cached_read_sheet(data: bytes, name: str, must_have: tuple):
    """read_sheet_with_header — bytes අනුව cache (widget එකක් වෙනස් කරන හැම පාරම file නැවත කියවන්නේ නෑ)."""
    f = io.BytesIO(data)
    f.name = name
    return read_sheet_with_header(f, list(must_have))


# ── License_Plate_Contents (Körber) — Allocation = Load ID, Quantity × 1000 ──────
LP_QTY_DIVISOR = 1000


def _upc(v):
    """'657001322701-GRN-1506784' → '657001322701' (Pick report Supplier එකේ GRN suffix)."""
    return re.sub(r'-GRN-.*$', '', sv(v).strip(), flags=re.IGNORECASE)


PICK_SHEET_PREFS = ['physicalpickreport', 'pickreport']


@st.cache_data(show_spinner=False, max_entries=8)
def read_pick_report(data: bytes, name: str):
    """WMS_REQ-*.xlsx → 'Physical Pick_Report' sheet (නැත්නම් 'Pick_Report'). Returns (df, sheet)."""
    f = io.BytesIO(data)
    f.name = name
    if name.lower().endswith('.csv'):
        return read_sheet_with_header(f, ['Pallet', 'Actual Qty']), 'CSV'
    sheets = pd.ExcelFile(f).sheet_names
    order = []
    for pref in PICK_SHEET_PREFS:
        order += [sh for sh in sheets if _norm_col_key(sh) == pref and sh not in order]
    order += [sh for sh in sheets if 'pick' in sh.lower() and sh not in order]
    order += [sh for sh in sheets if sh not in order]
    for sh in order:
        df = read_sheet_with_header(f, ['Pallet', 'Actual Qty'], sheet_name=sh)
        if df is not None and not df.empty:
            return df, sh
    return None, None


def prepare_pick_report(pk):
    """Pick report → PL source rows. Ref No (Pallet) = Gen Pallet ID ඇත්නම් එය, නැත්නම් Pallet.
    Supplier GRN suffix ඉවත් කරයි. Actual Qty = pick කළ qty."""
    pk = pk.copy()
    c_pal, c_gen = _col(pk, 'Pallet'), _col(pk, 'Gen Pallet ID')
    c_sup = _col(pk, 'Supplier')
    pk['Orig Pallet'] = pk[c_pal].map(sv)
    if c_gen:
        gen = pk[c_gen].map(sv).str.strip()
        pk[c_pal] = gen.where(gen != '', pk[c_pal].map(sv))
    if c_sup:
        pk[c_sup] = pk[c_sup].map(_upc)
    return pk


def build_pick_verify(pick_f, lp, load_ids):
    """License Plate (Quantity/1000) vs Physical Pick_Report — Ref (Gen Pallet ID / Pallet) අනුව."""
    pats = _id_pats(load_ids)
    lp_f = lp[lp['Allocation'].map(lambda a: any(p.search(a) for p in pats))].reset_index(drop=True)
    c_pal, c_q, c_sup = _col(pick_f, 'Pallet'), _col(pick_f, 'Actual Qty'), _col(pick_f, 'Supplier')
    c_lid = _col(pick_f, 'Generated Load ID') or _col(pick_f, 'Load Id')
    c_loc, c_lot = _col(pick_f, 'Location Id'), _col(pick_f, 'Lot Number')
    pq, pinfo = {}, {}
    for _, r in pick_f.iterrows():
        k = _key(r[c_pal])
        pq[k] = pq.get(k, 0) + (_num(r[c_q], 0) or 0)
        pinfo.setdefault(k, r)
    rows, seen = [], set()
    for _, a in lp_f.iterrows():
        k = _key(a['Pallet'])
        seen.add(k)
        q = pq.get(k)
        status = ('NOT IN PICK REPORT' if q is None
                  else 'MATCHED' if abs(q - a['LP Qty']) < 1e-9 else 'QTY MISMATCH')
        inf = pinfo.get(k)
        rows.append({'Load ID': a['Load ID'], 'Pallet': a['Pallet'], 'Lot Number': a['Lot Number'],
                     'Location': a['Location'],
                     'UPC': _int_if_whole(inf[c_sup]) if inf is not None and c_sup else '',
                     'Allocated Qty (LP/1000)': _int_if_whole(a['LP Qty']),
                     'Pick Report Qty': '' if q is None else _int_if_whole(q),
                     'Status': status})
    for k, q in pq.items():
        if k not in seen:
            inf = pinfo[k]
            rows.append({'Load ID': sv(inf[c_lid]) if c_lid else '', 'Pallet': sv(inf[c_pal]),
                         'Lot Number': sv(inf[c_lot]) if c_lot else '',
                         'Location': sv(inf[c_loc]) if c_loc else '',
                         'UPC': _int_if_whole(inf[c_sup]) if c_sup else '',
                         'Allocated Qty (LP/1000)': '', 'Pick Report Qty': _int_if_whole(q),
                         'Status': 'NOT ALLOCATED IN KORBER'})
    return pd.DataFrame(rows, columns=['Load ID', 'Pallet', 'Lot Number', 'Location', 'UPC',
                                       'Allocated Qty (LP/1000)', 'Pick Report Qty', 'Status'])


def prepare_lp(lp_df):
    """LP report normalize: Pallet, Lot, Location, LP Qty (= Quantity / 1000), Allocation, Load ID."""
    c_lp, c_alloc = _col(lp_df, 'License Plate'), _col(lp_df, 'Allocation')
    c_q, c_lot, c_loc = _col(lp_df, 'Quantity'), _col(lp_df, 'Lot Number'), _col(lp_df, 'Location')
    out = pd.DataFrame({
        'Pallet':     lp_df[c_lp].map(sv).str.strip(),
        'Lot Number': lp_df[c_lot].map(sv) if c_lot else '',
        'Location':   lp_df[c_loc].map(sv) if c_loc else '',
        'LP Qty':     lp_df[c_q].map(lambda v: (_num(v, 0) or 0) / LP_QTY_DIVISOR) if c_q else 0.0,
        'Allocation': lp_df[c_alloc].map(sv).str.strip(),
    })
    out['Load ID'] = out['Allocation'].map(
        lambda a: (re.search(r'(SO-.+)$', a, re.IGNORECASE).group(1)
                   if re.search(r'(SO-.+)$', a, re.IGNORECASE) else a))
    return out[out['Pallet'] != ''].reset_index(drop=True)


def lp_load_ids(lp) -> list:
    if lp is None or lp.empty:
        return []
    a = lp[~lp['Allocation'].str.lower().isin(['storage', ''])]
    return sorted(a['Load ID'].unique().tolist())


def _id_pats(load_ids):
    return [re.compile(r'(?<![A-Za-z0-9])' + re.escape(l.strip()) + r'(?![A-Za-z0-9])', re.IGNORECASE)
            for l in load_ids if l.strip()]


@st.cache_data(ttl=300, show_spinner=False)
def _db_pick_snapshot():
    """System DB: master_pick_data + master_partial_data (attributes + system pick qty)."""
    try:
        mp = DBManager.read_table("master_pick_data")
    except Exception:
        mp = pd.DataFrame()
    try:
        pp = DBManager.read_table("master_partial_data")
    except Exception:
        pp = pd.DataFrame()
    return mp, pp


def build_alloc_inventory(inv_full, lp, load_ids, use_db=True):
    """Load ID එකට allocate වූ pallets (LP report) → Packing List එකට inventory rows.
    Attributes: ① Inventory Report → ② System DB pick data (Gen Pallet ID → original pallet)
    Qty = LP Quantity / 1000 (allocate කළ හරියටම qty — partial pallets ද නිවැරදි)."""
    pats = _id_pats(load_ids)
    lp_f = lp[lp['Allocation'].map(lambda a: any(p.search(a) for p in pats))].reset_index(drop=True)
    inv_cols = list(inv_full.columns)
    c_pal = _col(inv_full, 'Pallet')
    inv_by_pal = {}
    for _, r in inv_full.iterrows():
        inv_by_pal.setdefault(_key(r[c_pal]), r)

    mp, pp = _db_pick_snapshot() if use_db else (pd.DataFrame(), pd.DataFrame())
    db_by_pal, gen_to_pal = {}, {}
    if not mp.empty and 'Pallet' in mp.columns:
        for _, r in mp.iloc[::-1].iterrows():               # අලුත්ම record එක
            db_by_pal.setdefault(_key(r['Pallet']), r)
    if not pp.empty and 'Gen Pallet ID' in pp.columns:
        for _, r in pp.iterrows():
            if not _blank(r['Gen Pallet ID']):
                gen_to_pal.setdefault(_key(r['Gen Pallet ID']), _key(r.get('Pallet', '')))

    rows, srcs = [], []
    for _, a in lp_f.iterrows():
        k = _key(a['Pallet'])
        base, src = inv_by_pal.get(k), 'Inventory Report'
        if base is None:
            orig = gen_to_pal.get(k)
            if orig is None:
                m = re.match(r'^(.+)-P\d{1,6}$', k)        # 2017000208A-P0001 → 2017000208A
                orig = m.group(1) if m else None
            base = inv_by_pal.get(orig) if orig else None
            src = 'Inventory Report (orig pallet)'
            if base is None:
                base = db_by_pal.get(k) if k in db_by_pal else (db_by_pal.get(orig) if orig else None)
                src = 'System DB'
        rec = {c: '' for c in inv_cols}
        if base is not None:
            bmap = {_norm_col_key(i): i for i in base.index}
            for c in inv_cols:
                bc = bmap.get(_norm_col_key(c))
                if bc is not None:
                    rec[c] = base[bc]
        else:
            src = 'Not found'
            rec[_col(inv_full, 'Lot Number') or 'Lot Number'] = a['Lot Number']
        rec[c_pal] = a['Pallet']
        rec[_col(inv_full, 'Actual Qty') or 'Actual Qty'] = a['LP Qty']
        if _col(inv_full, 'Location Id'):
            rec[_col(inv_full, 'Location Id')] = a['Location']
        rec['__Load ID'] = a['Load ID']
        rows.append(rec)
        srcs.append(src)
    out = pd.DataFrame(rows, columns=inv_cols + ['__Load ID']) if rows else pd.DataFrame(columns=inv_cols)
    if rows:
        out['__src'] = srcs
    return out, lp_f


def build_alloc_verify(inv_full, lp_f, load_ids, use_db=True):
    """Allocation verify — Körber LP (Quantity/1000) vs System pick (master_pick_data / partial)
    vs Inventory Report, pallet එකෙන් pallet එකට."""
    pats = _id_pats(load_ids)
    c_pal, c_q = _col(inv_full, 'Pallet'), _col(inv_full, 'Actual Qty')
    c_sup = _col(inv_full, 'Supplier')
    inv_q = {_key(r[c_pal]): _num(r[c_q], 0) for _, r in inv_full.iterrows()} if c_pal and c_q else {}

    sys_q, sys_upc = {}, {}
    mp, pp = _db_pick_snapshot() if use_db else (pd.DataFrame(), pd.DataFrame())
    gen_for = {}                                            # (orig pallet, load) → gen id
    if not pp.empty and {'Gen Pallet ID', 'Pallet', 'Load ID'}.issubset(pp.columns):
        for _, r in pp.iterrows():
            if any(p.search(sv(r['Load ID'])) for p in pats) and not _blank(r['Gen Pallet ID']):
                gen_for[(_key(r['Pallet']), sv(r['Load ID']))] = _key(r['Gen Pallet ID'])
    if not mp.empty and 'Pallet' in mp.columns:
        lcol = 'Generated Load ID' if 'Generated Load ID' in mp.columns else 'Load Id'
        if lcol in mp.columns:
            sel = mp[mp[lcol].map(lambda v: any(p.search(sv(v)) for p in pats))]
            for _, r in sel.iterrows():
                pk, lid = _key(r['Pallet']), sv(r[lcol])
                k = gen_for.get((pk, lid), pk)              # partial pick → Gen Pallet ID එකෙන්
                sys_q[k] = sys_q.get(k, 0) + (_num(r.get('Actual Qty'), 0) or 0)
                sys_upc[k] = _int_if_whole(r.get('Supplier'))

    rows = []
    for _, a in lp_f.iterrows():
        k = _key(a['Pallet'])
        lpq = a['LP Qty']
        sq = sys_q.get(k)
        if not use_db or not sys_q:
            status = 'ALLOCATED' if lpq > 0 else 'ZERO QTY'
        elif sq is None:
            status = 'NOT IN SYSTEM PICK'
        elif abs(sq - lpq) < 1e-9:
            status = 'MATCHED'
        else:
            status = 'QTY MISMATCH'
        rows.append({'Load ID': a['Load ID'], 'Pallet': a['Pallet'], 'Lot Number': a['Lot Number'],
                     'Location': a['Location'], 'UPC': sys_upc.get(k, ''),
                     'Allocated Qty (LP/1000)': _int_if_whole(lpq),
                     'System Pick Qty': '' if sq is None else _int_if_whole(sq),
                     'Inventory Report Qty': '' if k not in inv_q else _int_if_whole(inv_q[k]),
                     'Status': status})
    lp_keys = {_key(p) for p in lp_f['Pallet']}
    for k, q in sys_q.items():
        if k not in lp_keys:
            rows.append({'Load ID': '', 'Pallet': k, 'Lot Number': '', 'Location': '', 'UPC': sys_upc.get(k, ''),
                         'Allocated Qty (LP/1000)': '', 'System Pick Qty': _int_if_whole(q),
                         'Inventory Report Qty': '' if k not in inv_q else _int_if_whole(inv_q[k]),
                         'Status': 'PICKED BUT NOT ALLOCATED'})
    return pd.DataFrame(rows, columns=['Load ID', 'Pallet', 'Lot Number', 'Location', 'UPC',
                                       'Allocated Qty (LP/1000)', 'System Pick Qty',
                                       'Inventory Report Qty', 'Status'])


def alloc_verify_to_excel(ver_df, cmp_df) -> bytes:
    out = io.BytesIO()
    with pd.ExcelWriter(out, engine='xlsxwriter') as w:
        wb = w.book
        hdr = wb.add_format({'bold': True, 'bg_color': '#404040', 'font_color': '#FFFFFF', 'border': 1})
        bad = wb.add_format({'bg_color': '#FFC7CE'})
        for name, df in (('Allocation_Verify', ver_df), ('UPC_Comparison', cmp_df)):
            df.to_excel(w, sheet_name=name, index=False)
            ws = w.sheets[name]
            for ci, c in enumerate(df.columns):
                ws.write(0, ci, c, hdr)
                ws.set_column(ci, ci, 20)
            if len(df):
                sc = xl_col_to_name(list(df.columns).index('Status'))
                ws.conditional_format(1, 0, len(df), len(df.columns) - 1, {
                    'type': 'formula', 'format': bad,
                    'criteria': f'=AND(${sc}2<>"MATCHED",${sc}2<>"ALLOCATED")'})
            ws.freeze_panes(1, 0)
    return out.getvalue()


def build_comparison(req_f, inv_f):
    """Module4 RenameAndCompareFiles — UPC අනුව Cus Qty vs Inv Qty."""
    inv_up, cus_up = _col(inv_f, 'Supplier'), 'Product UPC'
    inv_q = _col(inv_f, 'Actual Qty')
    cus = {}
    for _, r in req_f.iterrows():
        k = _key(_upc(r[cus_up]))
        cus[k] = cus.get(k, 0) + (_num(r['PICK QTY'], 0) or 0)
    inv = {}
    if inv_up and inv_q:
        for _, r in inv_f.iterrows():
            k = _key(_upc(r[inv_up]))
            inv[k] = inv.get(k, 0) + (_num(r[inv_q], 0) or 0)
    rows = []
    # macro එක inventory keys විතරයි බැලුවේ — Customer ඉල්ලලා inventory එකේ නැති UPC ත් දැන් පෙන්වයි
    for k in list(inv.keys()) + [k for k in cus if k not in inv]:
        c, i = cus.get(k, 0), inv.get(k, 0)
        rows.append({'ID': _int_if_whole(k) if k else '(UPC not found)', 'Cus Qty': _int_if_whole(c), 'Inv Qty': _int_if_whole(i),
                     'Status': 'MATCHED' if abs(c - i) < 1e-9 else 'MISMATCH'})
    return pd.DataFrame(rows, columns=['ID', 'Cus Qty', 'Inv Qty', 'Status'])


def build_packing_list(inv_full, inv_f, req_f, sl_value):
    """Module5 GeneratePLReport + Module6 ProcessInventoryAndPL (blank fill)."""
    g = lambda name: _col(inv_f, name)
    c_pal, c_desc, c_sup, c_lot = g('Pallet'), g('Supplier Desc'), g('Supplier'), g('Lot Number')
    c_plant, c_style, c_color, c_size = g('Plant'), g('Style'), g('Color'), g('Size')
    c_qty, c_net, c_gross = g('Actual Qty'), g('Current Net Weight'), g('Current Gross Weight')
    c_itemid, c_vendor = g('Item Id'), g('Vendor Name')

    # Requirement info — UPC අනුව (macro එක 2 වෙනි row එක විතරයි ගත්තේ; එකම SO නම් ප්‍රතිඵලය සමානයි)
    first = req_f.iloc[0] if not req_f.empty else pd.Series(dtype=object)
    by_upc = {}
    for _, r in req_f.iterrows():
        by_upc.setdefault(_key(_upc(r['Product UPC'])), r)

    def _v(row, col):
        return row[col] if col and col in row.index else None

    def _wt(v):
        f = _num(v)
        return None if f is None else round(f, 3)

    rows = []
    for n, (_, it) in enumerate(inv_f.iterrows(), start=1):
        upc = _upc(_v(it, c_sup))
        rq = by_upc.get(_key(upc), first)
        plant = sv(_v(it, c_plant))
        so_po, season = (plant.split('~', 1) + [''])[:2] if '~' in plant else (plant, '')
        rows.append({
            'CTN No': n, 'NO OF CTNs': 1, 'UOM': 'CTN',
            'Ref No.': sv(_v(it, c_pal)),
            'Item': None,
            'SL OR NON SL': sl_value,
            'Order Ref.': (_int_if_whole(rq.get('SO Number')) if len(rq)
                           else _int_if_whole(_v(it, g('SO Number'))) if g('SO Number') else None),
            'Composition': sv(_v(it, c_desc)) or None,
            'SO Cust Order Number': sv(rq.get('SO Cust Order Number', '')) or None if len(rq) else None,
            'Customer': sv(rq.get('Cust Name', '')) or None if len(rq) else None,
            'SKU BARCODE': _int_if_whole(upc),
            'Prod Code': sv(_v(it, c_lot)) or None,
            'SO & PO': _int_if_whole(so_po) if so_po else None,
            'Season': season or None,
            'Article No': sv(_v(it, c_style)) or None,
            'Description': sv(_v(it, c_color)) or None,
            'SIZE': sv(_v(it, c_size)) or None,
            'QTY': _int_if_whole(_v(it, c_qty)),
            'UOM.1': 'PCS',
            'Net WT in Kgs': _wt(_v(it, c_net)),
            'GROSS WT in Kgs': _wt(_v(it, c_gross)),
            'Item Id': sv(_v(it, c_itemid)) or None,
            'Vendor Name': sv(_v(it, c_vendor)) or None,
        })
    pl = pd.DataFrame(rows)

    # ── Module6: Composition හිස් lines → full inventory එකේ (Supplier Desc ඇති) pallet එකෙන් fill ──
    #    Ref No එක ඇතුලේ Pallet එක තිබේ නම් match (TS10312501-3 ⊂ TS10312501-3-J7894).
    #    🐛 FIX: macro එක 'Net WT in Kgs' inventory එකේ හෙව්වා (නෑ) — weights fill වුනේ නෑ.
    #    දැන් Current Net/Gross Weight ගනී. පළමු match එක නොව දිගම (වඩාත් නිවැරදි) pallet එක.
    filled = 0
    f_pal, f_desc = _col(inv_full, 'Pallet'), _col(inv_full, 'Supplier Desc')
    if not pl.empty and f_pal and f_desc:
        src = inv_full[inv_full[f_desc].map(lambda v: not _blank(v))]
        f_net, f_gross, f_vend = (_col(inv_full, 'Current Net Weight'),
                                  _col(inv_full, 'Current Gross Weight'), _col(inv_full, 'Vendor Name'))
        pal_map = {}
        for _, r in src.iterrows():
            pal_map.setdefault(_key(r[f_pal]), r)
        pal_keys = sorted(pal_map.keys(), key=len, reverse=True)
        for i in pl.index[pl['Composition'].map(_blank)]:
            ref = _key(pl.at[i, 'Ref No.'])
            hit = pal_map.get(ref) or next((pal_map[k] for k in pal_keys if k and k in ref), None)
            if hit is None:
                continue
            pl.at[i, 'Composition'] = sv(hit[f_desc])
            if f_net and pl.at[i, 'Net WT in Kgs'] is None:
                pl.at[i, 'Net WT in Kgs'] = _wt(hit[f_net])
            if f_gross and pl.at[i, 'GROSS WT in Kgs'] is None:
                pl.at[i, 'GROSS WT in Kgs'] = _wt(hit[f_gross])
            if f_vend and _blank(pl.at[i, 'Vendor Name']):
                pl.at[i, 'Vendor Name'] = sv(hit[f_vend])
            filled += 1
    return pl, filled


def pl_to_excel(pl: pd.DataFrame) -> bytes:
    """PL.xlsx format — Sheet1, header row 1, plain (macro output එකේ විදිහටම)."""
    out = io.BytesIO()
    wb = __import__('xlsxwriter').Workbook(out, {'in_memory': True, 'nan_inf_to_errors': True})
    wb.formats[0].set_font_name('Aptos Narrow')
    ws = wb.add_worksheet('Sheet1')
    num0 = wb.add_format({'num_format': '0', 'font_name': 'Aptos Narrow'})
    for ci, (h, w) in enumerate(zip(PL_HEADERS, PL_COL_WIDTHS)):
        ws.write_string(0, ci, h)
        ws.set_column(ci, ci, w)
    keys = PL_HEADERS[:18] + ['UOM.1'] + PL_HEADERS[19:]
    for ri, rec in enumerate(pl.to_dict('records'), start=1):
        for ci, k in enumerate(keys):
            v = rec.get(k)
            if v is None or _blank(v):
                continue
            if k == 'SKU BARCODE' and isinstance(v, (int, float)):
                ws.write_number(ri, ci, v, num0)
            elif isinstance(v, (int, float)):
                ws.write_number(ri, ci, v)
            else:
                ws.write_string(ri, ci, str(v))
    wb.close()
    return out.getvalue()


def comparison_to_excel(cmp_df: pd.DataFrame) -> bytes:
    """Final_Summary_*.xlsx format — Comparison_Summary sheet, MISMATCH = රතු/සුදු."""
    out = io.BytesIO()
    wb = __import__('xlsxwriter').Workbook(out, {'in_memory': True})
    wb.formats[0].set_font_name('Aptos Narrow')
    ws = wb.add_worksheet('Comparison_Summary')
    bold = wb.add_format({'bold': True, 'font_name': 'Aptos Narrow'})
    red = wb.add_format({'bg_color': '#FF0000', 'font_color': '#FFFFFF', 'font_name': 'Aptos Narrow'})
    red0 = wb.add_format({'bg_color': '#FF0000', 'font_color': '#FFFFFF', 'num_format': '0', 'font_name': 'Aptos Narrow'})
    num0 = wb.add_format({'num_format': '0', 'font_name': 'Aptos Narrow'})
    for ci, h in enumerate(['ID', 'Cus Qty', 'Inv Qty', 'Status']):
        ws.write_string(0, ci, h, bold)
    for ri, r in enumerate(cmp_df.to_dict('records'), start=1):
        mis = r['Status'] == 'MISMATCH'
        idv = r['ID']
        if isinstance(idv, (int, float)):
            ws.write_number(ri, 0, idv, red0 if mis else num0)
        else:
            ws.write_string(ri, 0, sv(idv), red if mis else None)
        ws.write_number(ri, 1, float(r['Cus Qty'] or 0), red if mis else None)
        ws.write_number(ri, 2, float(r['Inv Qty'] or 0), red if mis else None)
        ws.write_string(ri, 3, r['Status'], red if mis else None)
    ws.set_column(0, 0, 14); ws.set_column(1, 2, 8); ws.set_column(3, 3, 11)
    wb.close()
    return out.getvalue()


# ── HKREF ─────────────────────────────────────────────────────────────────────
def read_pl_sheet(file):
    """PL-Sheet (user edit කළ Packing List) කියවයි. Macro එක Rows 1-7 delete කළා — දැන්
    'Ref No.' header row එක auto-detect කරයි. Returns dict: cells grid, merges, col map."""
    import openpyxl
    file.seek(0)
    wb = openpyxl.load_workbook(io.BytesIO(file.read()), data_only=True)
    file.seek(0)
    ws = wb.worksheets[0]
    hdr = None
    for r in range(1, min(ws.max_row, 30) + 1):
        keys = {_norm_col_key(ws.cell(r, c).value) for c in range(1, ws.max_column + 1)
                if not _blank(ws.cell(r, c).value)}
        if 'refno' in keys and ('qty' in keys or 'noofctns' in keys):
            hdr = r
            break
    if hdr is None:
        return None
    colmap = {}
    for c in range(1, ws.max_column + 1):
        k = _norm_col_key(ws.cell(hdr, c).value)
        if k and k not in colmap:
            colmap[k] = c
    ref_c = colmap['refno']
    data_rows = [r for r in range(hdr + 1, ws.max_row + 1) if not _blank(ws.cell(r, ref_c).value)
                 and _norm_col_key(ws.cell(r, ref_c).value) != 'refno']
    if not data_rows:
        return {'rows': [], 'ws': ws, 'colmap': colmap, 'first': hdr + 1, 'last': hdr}
    first, last = data_rows[0], data_rows[-1]
    return {'ws': ws, 'colmap': colmap, 'first': first, 'last': last,
            'merges': [m for m in ws.merged_cells.ranges if m.min_row >= first and m.max_row <= last]}


def read_outbound_lookup(file):
    """Outbound_Staged_Licence_Plate — Hu Id → (Client So Line, Customer Ref Number)."""
    df = read_sheet_with_header(file, ['Hu Id'])
    if df is None:
        return None, 0
    hu, csl, crn = _col(df, 'Hu Id'), _col(df, 'Client So Line'), _col(df, 'Customer Ref Number')
    lk = {}
    for _, r in df.iterrows():
        k = _key(r[hu])
        if k and k not in lk:
            lk[k] = (sv(r[csl]) if csl else '', sv(r[crn]) if crn else '')
    return lk, len(df)


def db_ref_lookup():
    """Fallback: system DB (master_pick_data + master_partial_data) — Pallet / Gen Pallet ID →
    (Client So Line, Customer Ref Number)."""
    lk = {}
    try:
        mp = DBManager.read_table("master_pick_data")
        if not mp.empty and 'Pallet' in mp.columns:
            for _, r in mp.iterrows():
                k = _key(r['Pallet'])
                if k and k not in lk:
                    lk[k] = (sv(r.get('Client So Line', '')), sv(r.get('Customer Ref Number', '')))
        pp = DBManager.read_table("master_partial_data")
        if not pp.empty and 'Gen Pallet ID' in pp.columns:
            for _, r in pp.iterrows():
                g, p = _key(r['Gen Pallet ID']), _key(r.get('Pallet', ''))
                if g and g not in lk and p in lk:
                    lk[g] = lk[p]
    except Exception:
        pass
    return lk


def build_ref(pl_info, outbound_lk, db_lk=None):
    """Module2 CopyDataWithMapping + Module3 Vlookup. Header නම් අනුව map කරයි
    (macro: B→A, D→B, E→C, F→D, H→E, L→F, R→I, T→J, U→K, V→L, W→M, X→N, Y→O)."""
    ws, cm = pl_info['ws'], pl_info['colmap']
    first, last = pl_info['first'], pl_info['last']
    dim_c = cm.get('dimensionscm')
    src = {  # REF col index (0-based) → PL-Sheet col (1-based)
        0: cm.get('noofctns'), 1: cm.get('refno'), 2: cm.get('item'), 3: cm.get('slornonsl'),
        4: cm.get('composition'), 5: cm.get('prodcode'), 8: cm.get('qty'),
        9: cm.get('netwtinkgs'), 10: cm.get('grosswtinkgs'),
        11: dim_c, 12: dim_c + 1 if dim_c else None, 13: dim_c + 2 if dim_c else None,
        14: cm.get('volume'),
    }
    grid, stats = [], {'outbound': 0, 'db': 0, 'missing': []}
    for r in range(first, last + 1):
        row = [None] * 15
        for dc, sc in src.items():
            if sc and dc != 14:
                v = ws.cell(r, sc).value
                row[dc] = None if _blank(v) else v
        # Ref No → number (Module3: "Convert Ref No. Column to Number")
        ref = row[1]
        if isinstance(ref, str) and re.fullmatch(r'\d+', ref.strip()):
            row[1] = int(ref.strip())
        elif isinstance(ref, float) and ref == int(ref):
            row[1] = int(ref)
        k = _key(ref)
        hit = outbound_lk.get(k) if outbound_lk else None
        if hit:
            stats['outbound'] += 1
        elif db_lk is not None and k:
            hit = db_lk.get(k)
            if hit is None and '-' in k:            # 2008900059-J4859 → 2008900059
                parts = k.split('-')
                for n in range(len(parts) - 1, 0, -1):
                    hit = db_lk.get('-'.join(parts[:n]))
                    if hit:
                        break
            if hit:
                stats['db'] += 1
        if hit:
            row[6], row[7] = (hit[0] or None), (hit[1] or None)
        elif k:
            stats['missing'].append(sv(ref))
        # Volume = L*M*N/1000000 (source එකේ volume/dims තියෙන rows වලට)
        has_vol = src[14] and not _blank(ws.cell(r, src[14]).value)
        if has_vol or any(row[c] is not None for c in (11, 12, 13)):
            row[14] = '__VOL__'
        grid.append(row)
    # Merges — mapped single-column merges පමණක් (macro: PasteSpecial xlPasteAll)
    inv_src = {}
    for dc, sc in src.items():
        if sc:
            inv_src.setdefault(sc, dc)
    merges = []
    for m in pl_info.get('merges', []):
        if m.min_col == m.max_col and m.min_col in inv_src:
            merges.append((m.min_row - first, m.max_row - first, inv_src[m.min_col]))
    return grid, merges, stats


def ref_to_excel(grid, merges) -> bytes:
    """REF.xlsx format — rows 1-2 header (merged), data row 3 සිට, අන්තිමට SUM total row."""
    out = io.BytesIO()
    wb = __import__('xlsxwriter').Workbook(out, {'in_memory': True})
    wb.formats[0].set_font_name('Aptos Narrow')
    ws = wb.add_worksheet('Sheet1')
    base = {'font_name': 'Aptos Narrow', 'font_size': 8, 'align': 'center', 'valign': 'vcenter', 'border': 1}
    hdr = wb.add_format({**base, 'bold': True, 'bg_color': REF_HDR_FILL, 'font_color': '#FFFFFF'})
    dat = wb.add_format({**base, 'bg_color': REF_DATA_FILL})
    tot = wb.add_format({**base, 'bg_color': REF_TOTAL_FILL})
    for ci, w in enumerate(REF_COL_WIDTHS):
        ws.set_column(ci, ci, w)
    ws.set_row(0, 17.5)
    for ci, h in enumerate(REF_HEADERS):
        if ci in (11, 12, 13):
            continue
        ws.merge_range(0, ci, 1, ci, h, hdr)
    ws.merge_range(0, 11, 0, 13, 'Dimensions (cm)', hdr)
    for ci, h in zip((11, 12, 13), ('L', 'W', 'H')):
        ws.write_string(1, ci, h, hdr)

    def _val(ri, ci):
        v = grid[ri][ci]
        if v == '__VOL__':
            r = ri + 3
            return f'=L{r}*M{r}*N{r}/1000000'
        return v

    def _write(r, c, v, fmt):
        if v is None:
            ws.write_blank(r, c, None, fmt)
        elif isinstance(v, str) and v.startswith('='):
            ws.write_formula(r, c, v, fmt)
        elif isinstance(v, (int, float)) and not isinstance(v, bool):
            ws.write_number(r, c, v, fmt)
        else:
            ws.write_string(r, c, str(v), fmt)

    covered = set()
    for r0, r1, c in merges:
        if r1 > r0:
            v = _val(r0, c)
            ws.merge_range(r0 + 2, c, r1 + 2, c, None, dat)
            _write(r0 + 2, c, v, dat)
            covered.update((r, c) for r in range(r0, r1 + 1))
    for ri, row in enumerate(grid):
        for ci in range(15):
            if (ri, ci) not in covered:
                _write(ri + 2, ci, _val(ri, ci), dat)
    last = len(grid) + 2                       # 1-based last data row
    tr = len(grid) + 2                         # 0-based total row
    totals = {0: f'=SUM(A3:A{last})', 8: f'=SUM(I3:I{last})', 9: f'=SUM(J3:J{last})',
              10: f'=SUM(K3:K{last})', 14: f'=SUM(O3:O{last})'}
    for ci in range(15):
        if ci in totals:
            ws.write_formula(tr, ci, totals[ci], tot)
        elif ci in (11, 12, 13):
            ws.write_blank(tr, ci, None, tot)
        else:
            ws.write_string(tr, ci, '', tot)
    ws.freeze_panes(2, 0)
    ws.set_zoom(106)
    wb.close()
    return out.getvalue()


# ── 4. App UI & Navigation ─────────────────────────────────────────────────────

if app_header():
    # ── Login අයින් කළා — user/role තව නෑ. සියලු menu options විවෘතයි. ──
    current_user = "System"

    st.markdown("""
    <style>
    h1 { font-size: 1.4rem !important; }
    h2 { font-size: 1.2rem !important; }
    h3 { font-size: 1.05rem !important; }
    </style>
    """, unsafe_allow_html=True)

    menu = ["📊 Dashboard & Tracking", "🚀 Picking Operations", "📋 Inventory Details Report",
            "🧾 Packing List & REF", "🔄 Revert/Delete Picks", "🩹 Damage Items", "🏷️ Vendor Maintain",
            "⚙️ Admin Settings"]

    choice = st.sidebar.radio("Navigation Menu", menu)

    # ==========================================================================
    # TAB 1: PICKING OPERATIONS
    # ==========================================================================
    if choice == "🚀 Picking Operations":
        st.title("📦 Inventory Picking Automation")
        st.caption("Inventory Report + Customer Requirement upload කරන්න → Options තෝරන්න → Generate. "
                   "Stock pick වෙන්නේ **Fifo Date** අනුව (පරණම stock එක මුලින්).")

        # ── ⚙️ Picking Options ─────────────────────────────────────────────────
        with st.expander("⚙️ Picking Options", expanded=False):
            oc1, oc2 = st.columns(2)
            pick_strategy = oc1.radio(
                "Pick Strategy", list(PICK_STRATEGIES.keys()),
                format_func=lambda k: PICK_STRATEGIES[k], key="opt_pick_strategy")
            tie_breaker = oc2.selectbox(
                "එකම Fifo Date එකක pallets කිහිපයක් ඇත්නම්",
                list(FIFO_TIE_BREAKERS.keys()),
                format_func=lambda k: FIFO_TIE_BREAKERS[k], key="opt_tie_breaker",
                disabled=(pick_strategy != 'FIFO'))
            fifo_use_time = oc1.checkbox(
                "Fifo Date එකේ වෙලාවත් (time) සලකන්න", value=False, key="opt_fifo_time",
                disabled=(pick_strategy != 'FIFO'),
                help="Off: දවස පමණක් — එකම දවසේ pallets tie-breaker අනුව. "
                     "On: '22/11/2023 14:43:07' වගේ වෙලාවත් අනුව පරණම එක මුලින්.")
            oc3, oc4 = st.columns(2)
            default_ship_mode = oc3.text_input(
                "Default Ship Mode (Shipent Mode column එක නැත්නම් / හිස් නම්)",
                value="", placeholder="e.g. PBC / SEA / AIR", key="opt_default_ship").strip().upper()
            lid_space_mode = oc4.selectbox(
                "Load ID එකේ SO Number spaces",
                ["keep", "dash", "remove"],
                format_func=lambda k: {"keep": "එලෙසම තබන්න (SO-SS27 RTL CMB-P-001)",
                                       "dash": "'-' කරන්න (SO-SS27-RTL-CMB-P-001)",
                                       "remove": "ඉවත් කරන්න (SO-SS27RTLCMB-P-001)"}[k],
                key="opt_lid_space")
            add_req_sheet = st.checkbox("Excel report එකට Load ID සහිත Requirement sheet එකක් එකතු කරන්න",
                                        value=True, key="opt_req_sheet")

        tc1, tc2 = st.columns([3, 1])
        tc1.markdown("**Customer Requirement format:** " + " | ".join(f"`{c}`" for c in REQ_TEMPLATE_COLS))
        tc2.download_button("⬇️ Requirement Template", data=build_req_template(),
                            file_name="Customer_Requirement_Template.xlsx",
                            mime="application/vnd.ms-excel", use_container_width=True)

        col1, col2 = st.columns(2)
        inv_file = col1.file_uploader("1. Upload Inventory Report", type=['csv', 'xlsx'])
        req_file = col2.file_uploader("2. Upload Customer Requirement", type=['csv', 'xlsx'])

        def _read_upload(f, inventory=False):
            f.seek(0)
            if f.name.lower().endswith('.csv'):
                df = (pd.read_csv(f, keep_default_na=False, na_values=['']) if inventory
                      else pd.read_csv(f, dtype={'Product UPC': str}))
            else:
                df = (pd.read_excel(f, keep_default_na=False, na_values=['']) if inventory
                      else pd.read_excel(f))
            f.seek(0)
            return df

        # ── 👀 Upload Preview (process කරන්න කලින්) ───────────────────────────
        if inv_file or req_file:
            pv1, pv2 = st.columns(2)
            if inv_file:
                try:
                    _inv_pv = _read_upload(inv_file, inventory=True)
                    _ipm = {str(c).strip().lower(): c for c in _inv_pv.columns}
                    _q = pd.to_numeric(_inv_pv[_ipm['actual qty']], errors='coerce').fillna(0) \
                        if 'actual qty' in _ipm else pd.Series(dtype=float)
                    _fd = parse_fifo_dates(_inv_pv[_ipm['fifo date']]) if 'fifo date' in _ipm else pd.Series(dtype='datetime64[ns]')
                    with pv1.container(border=True):
                        st.markdown("**📦 Inventory**")
                        a, b, c = st.columns(3)
                        a.metric("Pallets", f"{len(_inv_pv):,}")
                        b.metric("Total Qty", f"{_q.sum():,.0f}")
                        c.metric("UPCs", f"{_inv_pv[_ipm['supplier']].nunique():,}" if 'supplier' in _ipm else "—")
                        if 'fifo date' not in _ipm:
                            st.warning("⚠️ Inventory එකේ **Fifo Date** column එක නෑ — FIFO වෙනුවට Qty order එකෙන් pick වේ.")
                        elif _fd.notna().any():
                            st.caption(f"📅 Fifo Date: **{_fd.min():%d/%m/%Y}** → **{_fd.max():%d/%m/%Y}**"
                                       + (f" · Date නැති pallets {int(_fd.isna().sum())} (අන්තිමට pick වේ)" if _fd.isna().any() else ""))
                except Exception as e:
                    pv1.error(f"Inventory file කියවන්න බෑ: {e}")
            if req_file:
                try:
                    _req_pv = _read_upload(req_file)
                    _rmap, _found, _miss = resolve_req_columns(_req_pv)
                    _rp = _req_pv.rename(columns=_rmap)
                    with pv2.container(border=True):
                        st.markdown("**🧾 Customer Requirement**")
                        a, b, c = st.columns(3)
                        a.metric("Lines", f"{len(_rp.dropna(how='all')):,}")
                        a_qty = pd.to_numeric(_rp['PICK QTY'].astype(str).str.replace(',', ''), errors='coerce').sum() \
                            if 'PICK QTY' in _rp.columns else 0
                        b.metric("Total Qty", f"{a_qty:,.0f}")
                        c.metric("SO Numbers", f"{_rp['SO Number'].nunique():,}" if 'SO Number' in _rp.columns else "—")
                        st.caption("Column mapping: " + " · ".join(
                            f"{v} → **{k}**" for k, v in _found.items()))
                        if _miss:
                            _miss_show = [m for m in _miss if not (m == 'SHIP MODE: (SEA/AIR)' and default_ship_mode)]
                            if _miss_show:
                                st.error("❌ නැති columns: " + ", ".join(
                                    f"**{REQ_COLUMN_ALIASES[m][0]}**" for m in _miss_show))
                    with st.expander("🔎 Requirement preview", expanded=False):
                        st.dataframe(_req_pv.astype(str), use_container_width=True, hide_index=True)
                except Exception as e:
                    pv2.error(f"Requirement file කියවන්න බෑ: {e}")

        if inv_file and req_file:
            if st.button("🚀 Generate Picks & Process", use_container_width=True, type="primary"):
                with st.spinner("🔄 Processing Data & Saving to Supabase..."):

                    inv = _read_upload(inv_file, inventory=True)
                    req = _read_upload(req_file)
                    req.columns = [str(c).strip() for c in req.columns]

                    inv_cols_lower = [str(c).strip().lower() for c in inv.columns]

                    INV_REQUIRED = ['pallet', 'actual qty']

                    req_rename, _req_found, missing_req = resolve_req_columns(req)
                    _, _inv_as_req, _ = resolve_req_columns(inv)
                    missing_inv = [c for c in INV_REQUIRED if c not in inv_cols_lower]

                    # ── Ship Mode column එක නැත්නම් Default Ship Mode option එක use කරයි ──
                    if 'SHIP MODE: (SEA/AIR)' in missing_req and default_ship_mode:
                        missing_req.remove('SHIP MODE: (SEA/AIR)')
                        req['SHIP MODE: (SEA/AIR)'] = default_ship_mode

                    req_cols_lower = [str(c).strip().lower() for c in req.columns]
                    req_has_inv_cols = 'pallet' in req_cols_lower and 'actual qty' in req_cols_lower
                    inv_has_req_cols = 'SO Number' in _inv_as_req and 'PICK QTY' in _inv_as_req

                    if req_has_inv_cols and inv_has_req_cols:
                        st.error("⚠️ Files swapped! Inventory file සහ Customer Requirement file correct slots හි upload කරන්න.")
                        st.stop()
                    if missing_req:
                        st.error("❌ Customer Requirement file හි required columns නොමැත: **"
                                 + ", ".join(REQ_COLUMN_ALIASES[m][0] for m in missing_req) + "**")
                        st.stop()
                    if missing_inv:
                        st.error(f"❌ Inventory file හි required columns නොමැත: **{', '.join(missing_inv)}**")
                        st.stop()

                    req = req.rename(columns=req_rename)

                    # ── Drop blank/incomplete trailing rows (e.g. Excel rows with only
                    # whitespace in SO Number / SHIP MODE but no Product UPC / PICK QTY).
                    # Without this, such rows produce a NaN 'Group' key which pandas'
                    # groupby() silently drops, leaving no Generated Load ID for them and
                    # causing an IndexError later in process_picking(). ──
                    req = req.replace(r'^\s*$', pd.NA, regex=True)
                    req = req.dropna(subset=['Product UPC', 'PICK QTY', 'SO Number'], how='any').reset_index(drop=True)
                    # ── Shipent Mode cell එක හිස් නම් Default Ship Mode option එක දමයි ──
                    if default_ship_mode:
                        req['SHIP MODE: (SEA/AIR)'] = req['SHIP MODE: (SEA/AIR)'].fillna(default_ship_mode)

                    # ── 🐛 FIX: PICK QTY එකේ number එකක් නොවන අගයක් ("1,200", "N/A")
                    # තිබුනොත් process_picking() එකේ float() එකෙන් ValueError එකක්
                    # ඇවිත් මුළු batch එකම crash වුනා. දැන් ඒවා වෙන් කරලා user ට
                    # පෙන්නලා, ඉතුරු rows එක්ක ඉදිරියට යයි. ──
                    _qty_num = pd.to_numeric(
                        req['PICK QTY'].astype(str).str.replace(',', '', regex=False).str.strip(),
                        errors='coerce')
                    _bad_qty = req[_qty_num.isna()]
                    if not _bad_qty.empty:
                        st.warning(f"⚠️ PICK QTY එක number එකක් නොවන rows **{len(_bad_qty)}** ක් "
                                   "skip කළා:")
                        st.dataframe(_bad_qty.astype(str), use_container_width=True)
                    req = req[_qty_num.notna()].reset_index(drop=True)
                    if req.empty:
                        st.error("❌ Customer Requirement file එකේ process කරන්න පුළුවන් rows නෑ.")
                        st.stop()

                    new_inv_cols = []
                    seen_inv = {}
                    for c in inv.columns:
                        c_str = str(c)
                        if c_str in seen_inv:
                            seen_inv[c_str] += 1
                            new_inv_cols.append(f"{c_str}.{seen_inv[c_str]}")
                        else:
                            seen_inv[c_str] = 0
                            new_inv_cols.append(c_str)
                    inv.columns = new_inv_cols

                    batch_id = f"REQ-{datetime.now().strftime('%Y%m%d-%H%M%S')}"

                    hist_df = DBManager.read_table("load_history")

                    # 27435.0 → 27435 (Excel number column එකේ හිස් cell එකක් තිබුනොත් float වේ)
                    req['SO Number']           = req['SO Number'].astype(str).str.strip().str.replace(r'\.0+$', '', regex=True)
                    req['Country Name']        = req['Country Name'].astype(str).str.strip()
                    req['SHIP MODE: (SEA/AIR)'] = req['SHIP MODE: (SEA/AIR)'].astype(str).str.strip()
                    req['Group'] = req['SO Number'] + "_" + req['Country Name'] + "_" + req['SHIP MODE: (SEA/AIR)']

                    load_id_map = {}
                    so_counts   = {}
                    new_hist_entries = []

                    if not hist_df.empty and 'SO Number' in hist_df.columns and 'Generated Load ID' in hist_df.columns and 'SHIP MODE' in hist_df.columns:
                        for _, hist_row in hist_df.iterrows():
                            so = str(hist_row.get('SO Number', '')).strip()
                            ship_m = str(hist_row.get('SHIP MODE', '')).strip().upper()
                            ship_p = SHIP_MODE_PREFIX.get(ship_m, ship_m[:3] if ship_m else 'X')
                            so_ship_k = f"{so}_{ship_p}"
                            so_counts[so_ship_k] = so_counts.get(so_ship_k, 0) + 1

                    existing_load_ids = set()
                    if not hist_df.empty and 'Generated Load ID' in hist_df.columns:
                        existing_load_ids = set(hist_df['Generated Load ID'].astype(str).tolist())

                    def _lid_so(v):
                        # Option: Load ID එකේ SO Number spaces (SO Number field එක වෙනස් නොවේ)
                        if lid_space_mode == 'dash':
                            return re.sub(r'\s+', '-', v)
                        if lid_space_mode == 'remove':
                            return re.sub(r'\s+', '', v)
                        return v

                    for group, data in req.groupby('Group'):
                        so_num    = data['SO Number'].iloc[0]
                        ship_mode_val = str(data['SHIP MODE: (SEA/AIR)'].iloc[0]).strip().upper()
                        # ── Ship Mode prefix: PBC → P, AIR → A, SEA → S, others → first 3 chars ──
                        ship_prefix = SHIP_MODE_PREFIX.get(ship_mode_val, ship_mode_val[:3] if ship_mode_val else 'X')
                        # ── Track count per SO + Ship Mode combination ──
                        so_ship_key = f"{so_num}_{ship_prefix}"
                        base_count  = so_counts.get(so_ship_key, 0)
                        count = base_count
                        while True:
                            count += 1
                            candidate_lid = f"SO-{_lid_so(so_num)}-{ship_prefix}-{count:03d}"
                            if candidate_lid not in existing_load_ids:
                                break
                        so_counts[so_ship_key] = count
                        existing_load_ids.add(candidate_lid)
                        load_id_map[group] = candidate_lid

                        new_hist_entries.append({
                            'Batch ID':           batch_id,
                            'Generated Load ID':  candidate_lid,
                            'SO Number':          so_num,
                            'Country Name':       data['Country Name'].iloc[0],
                            'SHIP MODE':          data['SHIP MODE: (SEA/AIR)'].iloc[0],
                            'Date':               datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                            'Pick Status':        'Pending',
                        })

                    req['Generated Load ID'] = req['Group'].map(load_id_map)

                    hist_save_ok = True
                    if new_hist_entries:
                        hist_save_ok = DBManager.insert_rows("load_history", new_hist_entries)

                    inv_original = inv.copy()
                    recon_stats = {}
                    inv = reconcile_inventory(inv, stats=recon_stats)
                    _pid_x = recon_stats.get('pick_id_excluded', [])
                    _gen_x = recon_stats.get('gen_excluded', {})
                    _sys_x = recon_stats.get('system_picked', {})
                    st.session_state['recon_note'] = (
                        f"🔒 Pick Id ≠ 0 → excluded pallets **{len(_pid_x)}** · "
                        f"🔁 System එකෙන් දැනටමත් pick කළ pallets **{len(_sys_x)}** "
                        f"(qty **{sum(_sys_x.values()):,.0f}** අඩු කළා) · "
                        f"✂️ Körber එකේ split වුනු system Gen Pallets **{len(_gen_x)}**")

                    pick_df, part_df, summ_df = process_picking(inv, req, batch_id, inv_original=inv_original,
                                                               pick_strategy=pick_strategy,
                                                               tie_breaker=tie_breaker,
                                                               fifo_use_time=fifo_use_time)

                    # ── Cannot-Pick Diagnostic ──────────────────────────────────
                    cannot_pick_rows = []
                    try:
                        inv_orig = _read_upload(inv_file, inventory=True)
                        inv_orig.columns = [str(c).strip() for c in inv_orig.columns]
                        inv_orig_col  = {str(c).strip().lower(): str(c).strip() for c in inv_orig.columns}
                        orig_pallet_col = inv_orig_col.get('pallet', 'Pallet')
                        orig_actual_col = inv_orig_col.get('actual qty', 'Actual Qty')
                        orig_sup_col    = inv_orig_col.get('supplier', 'Supplier')

                        def norm_sup(v):
                            try:
                                f = float(v)
                                return str(int(f)) if f == int(f) else str(f)
                            except:
                                return str(v).strip()

                        inv_orig[orig_actual_col] = pd.to_numeric(inv_orig[orig_actual_col], errors='coerce').fillna(0)
                        inv_orig[orig_sup_col]    = inv_orig[orig_sup_col].apply(norm_sup)

                        # reconcile_inventory එකේම ගණනය (Gen Pallet split rule එක ඇතුළුව)
                        mpd_picked = dict(recon_stats.get('system_picked', {}))
                        pick_id_locked = set(recon_stats.get('pick_id_excluded', []))

                        dmg_df    = DBManager.read_table("damage_items")
                        dmg_pallets = set()
                        if not dmg_df.empty and 'Pallet' in dmg_df.columns:
                            dmg_pallets = set(dmg_df['Pallet'].astype(str).str.strip().tolist())

                        inv_orig_by_upc = {}
                        if orig_sup_col in inv_orig.columns:
                            for upc_key, grp in inv_orig.groupby(orig_sup_col):
                                inv_orig_by_upc[str(upc_key).strip()] = grp

                        for _, summ_row in summ_df.iterrows():
                            upc       = str(summ_row.get('UPC', ''))
                            picked    = float(summ_row.get('Picked', 0))
                            requested = float(summ_row.get('Requested', 0))
                            if picked >= requested:
                                continue
                            missing    = requested - picked
                            upc_pallets = inv_orig_by_upc.get(upc)
                            if upc_pallets is None:
                                continue
                            for _, prow in upc_pallets.iterrows():
                                pallet   = str(prow.get(orig_pallet_col, '')).strip()
                                orig_qty = float(prow.get(orig_actual_col, 0))
                                already  = mpd_picked.get(pallet, 0)
                                avail    = max(0, orig_qty - already)
                                is_dmg   = pallet in dmg_pallets

                                if pallet in pick_id_locked:
                                    reason = "🔒 Pick Id ≠ 0 — Körber එකේ දැනටමත් pick වෙලා"
                                elif is_dmg:
                                    reason = "🔴 Damage Item — excluded from picks"
                                elif already >= orig_qty:
                                    reason = f"✅ Fully picked in previous batch (Picked={int(already)}, Inv={int(orig_qty)})"
                                elif already > 0:
                                    reason = f"⚠️ Partially picked — available balance: {int(avail)}"
                                elif orig_qty == 0:
                                    reason = "❌ Actual Qty = 0 in inventory"
                                else:
                                    reason = f"❓ Available={int(avail)} but not picked (check UPC match)"

                                cannot_pick_rows.append({
                                    'UPC': upc, 'Pallet': pallet,
                                    'Inv Actual Qty': int(orig_qty),
                                    'Already Picked': int(already),
                                    'Available Now': int(avail),
                                    'Requested': int(requested),
                                    'Shortage': int(missing),
                                    'Reason': reason,
                                })
                    except Exception:
                        pass

                    # ── Save to Supabase ────────────────────────────────────────
                    # 🐛 FIX: කලින් insert_rows() එකේ return value එක බැලුවේ නෑ —
                    # DB save එක fail වුනත් අන්තිමට "✅ Data Processed!" කියලා
                    # පෙන්නුවා. ඒ නිසා user හිතුවේ picks save වුනා කියලා, ඇත්තටම
                    # master_pick_data එකේ කිසිවක් තිබුනේ නෑ. දැන් fail වුනු table
                    # ලැයිස්තුවක් තියාගෙන අන්තිමට report කරයි.
                    save_failed = [] if hist_save_ok else ["load_history"]
                    if not pick_df.empty:
                        pick_save_df = pick_df[MASTER_PICK_HEADERS] if all(c in pick_df.columns for c in MASTER_PICK_HEADERS) else pick_df[[c for c in MASTER_PICK_HEADERS if c in pick_df.columns]]
                        rows_to_insert = pick_save_df.astype(object).where(pd.notnull(pick_save_df), None).to_dict('records')
                        if not DBManager.insert_rows("master_pick_data", rows_to_insert):
                            save_failed.append("master_pick_data")

                    if not part_df.empty:
                        mpd_headers = SHEET_HEADERS["Master_Partial_Data"]
                        for col in mpd_headers:
                            if col not in part_df.columns:
                                part_df[col] = None
                        rows_to_insert = part_df[mpd_headers].astype(object).where(pd.notnull(part_df[mpd_headers]), None).to_dict('records')
                        if not DBManager.insert_rows("master_partial_data", rows_to_insert):
                            save_failed.append("master_partial_data")

                    # Summary_Data — deduplicate by Load ID
                    existing_summ = DBManager.read_table("summary_data")
                    if not existing_summ.empty and 'Load ID' in existing_summ.columns and not summ_df.empty:
                        new_load_ids = set(summ_df['Load ID'].astype(str).tolist())
                        DBManager.delete_where("summary_data", "Load ID", list(new_load_ids))
                    if not summ_df.empty:
                        summ_db = summ_df.drop(columns=[c for c in SUMMARY_EXTRA_COLS if c in summ_df.columns])
                        if not DBManager.insert_rows("summary_data", summ_db.astype(object).where(pd.notnull(summ_db), None).to_dict('records')):
                            save_failed.append("summary_data")

                    # ── Build Excel output ──────────────────────────────────────
                    output = io.BytesIO()
                    with pd.ExcelWriter(output, engine='xlsxwriter') as writer:
                        wb = writer.book

                        if not pick_df.empty:
                            WMS_ONLY_COLS = ['Batch ID', 'SO Number', 'Generated Load ID',
                                             'Country Name', 'Pick Quantity', 'Remark',
                                             'Actual Qty', 'Order Type', 'Order Number',
                                             'Store Order Number', 'Customer Po Number', 'Load Id']
                            inv_orig_norm = inv_original.copy()
                            inv_orig_norm.columns = [str(c).strip() for c in inv_orig_norm.columns]
                            inv_orig_norm_map = {str(c).strip().lower(): str(c).strip() for c in inv_orig_norm.columns}
                            inv_orig_pallet_col = inv_orig_norm_map.get('pallet', 'Pallet')
                            inv_orig_norm['_pallet_key'] = inv_orig_norm[inv_orig_pallet_col].astype(str).str.strip()
                            inv_orig_dedup = inv_orig_norm.drop_duplicates(subset='_pallet_key').set_index('_pallet_key')

                            pick_df_wms = pick_df[MASTER_PICK_HEADERS + ['Gen Pallet ID']].copy()
                            pick_df_wms['_pallet_key'] = pick_df_wms['Pallet'].astype(str).str.strip()

                            NON_WMS_COLS = [c for c in MASTER_PICK_HEADERS if c not in WMS_ONLY_COLS]
                            inv_non_wms = inv_orig_dedup[[
                                col for col in [inv_orig_norm_map.get(c.strip().lower()) for c in NON_WMS_COLS]
                                if col is not None and col in inv_orig_dedup.columns
                            ]].copy()
                            inv_col_rename = {}
                            for c in NON_WMS_COLS:
                                matched = inv_orig_norm_map.get(c.strip().lower())
                                if matched and matched in inv_non_wms.columns and matched != c:
                                    inv_col_rename[matched] = c
                            inv_non_wms = inv_non_wms.rename(columns=inv_col_rename)
                            inv_non_wms.index.name = '_pallet_key'
                            inv_non_wms = inv_non_wms.reset_index()

                            pick_df_excel = pick_df_wms.merge(inv_non_wms, on='_pallet_key', how='left', suffixes=('', '_inv'))
                            for c in NON_WMS_COLS:
                                inv_c = c + '_inv'
                                if inv_c in pick_df_excel.columns:
                                    pick_df_excel[c] = pick_df_excel[inv_c].where(pick_df_excel[inv_c].notna(), pick_df_excel.get(c, ''))
                                    pick_df_excel.drop(columns=[inv_c], inplace=True)
                            EXCEL_PICK_COLS = MASTER_PICK_HEADERS + ['Gen Pallet ID']
                            for col in EXCEL_PICK_COLS:
                                if col not in pick_df_excel.columns:
                                    pick_df_excel[col] = ''
                            pick_df_excel = pick_df_excel[EXCEL_PICK_COLS].drop(columns=[c for c in ['_pallet_key'] if c in pick_df_excel.columns], errors='ignore')
                            pick_df_excel.to_excel(writer, sheet_name='Pick_Report', index=False)

                            hdr_fmt     = wb.add_format({'bold': True, 'bg_color': '#1A1A1A', 'font_color': '#FFFFFF', 'border': 1})
                            partial_hdr = wb.add_format({'bold': True, 'bg_color': '#1A6B3C', 'font_color': '#FFFFFF', 'border': 1})
                            int_fmt     = wb.add_format({'num_format': '0'})
                            float_fmt   = wb.add_format({'num_format': '0.######'})
                            BIG_INT_COLS = {'Supplier', 'Invoice Number 1', 'Stored Attribute Id', 'Gate Pass Id', 'Client So Line', 'Asn Line Number', 'S Qty'}
                            FLOAT_COLS   = {'Received Gross Weight', 'Current Gross Weight', 'Received Net Weight', 'Current Net Weight', 'Cbm', 'Container Type'}
                            ws_pick_xl = writer.sheets['Pick_Report']
                            for ci, col_name in enumerate(EXCEL_PICK_COLS):
                                ws_pick_xl.write(0, ci, col_name, partial_hdr if col_name == 'Gen Pallet ID' else hdr_fmt)
                                ws_pick_xl.set_column(ci, ci, 20 if col_name == 'Gen Pallet ID' else 18)
                                if col_name in BIG_INT_COLS:
                                    for ri in range(1, len(pick_df_excel) + 1):
                                        val = pick_df_excel.iloc[ri-1][col_name]
                                        if pd.notna(val) and str(val) not in ('', 'nan', 'None'):
                                            try: ws_pick_xl.write_number(ri, ci, int(float(str(val))), int_fmt)
                                            except: ws_pick_xl.write(ri, ci, str(val))
                                elif col_name in FLOAT_COLS:
                                    for ri in range(1, len(pick_df_excel) + 1):
                                        val = pick_df_excel.iloc[ri-1][col_name]
                                        if pd.notna(val) and str(val) not in ('', 'nan', 'None'):
                                            try: ws_pick_xl.write_number(ri, ci, float(str(val)), float_fmt)
                                            except: ws_pick_xl.write(ri, ci, str(val))
                            ws_pick_xl.freeze_panes(1, 0)

                        if not part_df.empty:
                            part_df.to_excel(writer, sheet_name='Partial_Report', index=False)
                            hdr_fmt2 = wb.add_format({'bold': True, 'bg_color': '#1A1A1A', 'font_color': '#FFFFFF', 'border': 1})
                            ws_part_xl = writer.sheets['Partial_Report']
                            for ci, col_name in enumerate(part_df.columns):
                                ws_part_xl.write(0, ci, col_name, hdr_fmt2)
                                ws_part_xl.set_column(ci, ci, 18)
                            ws_part_xl.freeze_panes(1, 0)

                        if not summ_df.empty:
                            summ_df.to_excel(writer, sheet_name='Variance_Summary', index=False)
                            ws_sum = writer.sheets['Variance_Summary']
                            _hdr3 = wb.add_format({'bold': True, 'bg_color': '#1A1A1A', 'font_color': '#FFFFFF', 'border': 1})
                            _short = wb.add_format({'bg_color': '#FFE0E0'})
                            for ci, col_name in enumerate(summ_df.columns):
                                ws_sum.write(0, ci, col_name, _hdr3)
                                ws_sum.set_column(ci, ci, 24 if col_name in ('Prod Name', 'Cust Name', 'FIFO Dates Picked') else 16)
                            _st_ci = list(summ_df.columns).index('Status')
                            ws_sum.conditional_format(1, 0, len(summ_df), len(summ_df.columns) - 1, {
                                'type': 'formula',
                                'criteria': f'=${xl_col_to_name(_st_ci)}2="Shortage"',
                                'format': _short})
                            ws_sum.freeze_panes(1, 0)

                        if add_req_sheet and not req.empty:
                            _req_out = req.drop(columns=['Group'], errors='ignore').rename(
                                columns={k: v for k, v in _req_found.items()}).copy()
                            _req_out.to_excel(writer, sheet_name='Requirement_LoadID', index=False)
                            ws_req = writer.sheets['Requirement_LoadID']
                            _hdr4 = wb.add_format({'bold': True, 'bg_color': '#1A6B3C', 'font_color': '#FFFFFF', 'border': 1})
                            for ci, col_name in enumerate(_req_out.columns):
                                ws_req.write(0, ci, col_name, _hdr4)
                                ws_req.set_column(ci, ci, 20)
                            _upc_name = _req_found.get('Product UPC', 'Product UPC')
                            _upc_ci = list(_req_out.columns).index(_upc_name)
                            for ri, v in enumerate(_req_out[_upc_name].tolist(), start=1):
                                try:
                                    f_v = float(v)
                                    ws_req.write_string(ri, _upc_ci, str(int(f_v)) if f_v == int(f_v) else str(v))
                                except (ValueError, TypeError):
                                    ws_req.write_string(ri, _upc_ci, sv(v))
                            ws_req.freeze_panes(1, 0)

                    st.session_state['processed_excel']  = output.getvalue()
                    st.session_state['summary_df']        = summ_df
                    st.session_state['batch_id']          = batch_id
                    st.session_state['pick_strategy_used'] = (
                        f"{PICK_STRATEGIES[pick_strategy]}"
                        + (f" · {'Date + Time' if fifo_use_time else 'Date only'}"
                           f" · Tie-breaker: {FIFO_TIE_BREAKERS[tie_breaker]}" if pick_strategy == 'FIFO' else ""))
                    st.session_state['show_verification'] = True
                    st.session_state['cannot_pick_rows']  = cannot_pick_rows
                    if save_failed:
                        st.error(f"❌ Batch **{batch_id}** — මේ tables වලට save වුනේ නෑ: "
                                 f"**{', '.join(save_failed)}**. උඩ error බලන්න. "
                                 "Excel report එක download කරගන්න පුළුවන්, නමුත් DB එක "
                                 "update වුනේ නෑ — නැවත try කරන්න.")
                    else:
                        st.success(f"✅ Data Processed! (Batch ID: {batch_id})")

        if st.session_state.get('show_verification', False):
            st.divider()
            st.subheader("📋 Verification: Customer Requirement vs Picked Data")
            if st.session_state.get('recon_note'):
                st.caption(st.session_state['recon_note'])
            _sd = st.session_state['summary_df']
            if _sd is not None and not _sd.empty:
                _req_t  = pd.to_numeric(_sd['Requested'], errors='coerce').fillna(0).sum()
                _pick_t = pd.to_numeric(_sd['Picked'], errors='coerce').fillna(0).sum()
                _short  = int((_sd['Status'] == 'Shortage').sum())
                k1, k2, k3, k4, k5 = st.columns(5)
                k1.metric("Load IDs", _sd['Load ID'].nunique())
                k2.metric("Requested Qty", f"{_req_t:,.0f}")
                k3.metric("Picked Qty", f"{_pick_t:,.0f}")
                k4.metric("Fill Rate", f"{(_pick_t / _req_t * 100) if _req_t else 0:.1f}%")
                k5.metric("Shortage Lines", _short, delta=None if _short == 0 else f"-{_short}",
                          delta_color="inverse" if _short else "off")
                st.caption(f"Pick Strategy: **{st.session_state.get('pick_strategy_used', '')}**")

                f1, f2 = st.columns([1, 3])
                _only_short = f1.toggle("Shortage පමණක්", value=False, key="ver_only_short")
                _load_sel = f2.multiselect("Load ID filter", sorted(_sd['Load ID'].astype(str).unique()),
                                           key="ver_load_filter")
                _view = _sd.copy()
                if _only_short:
                    _view = _view[_view['Status'] == 'Shortage']
                if _load_sel:
                    _view = _view[_view['Load ID'].astype(str).isin(_load_sel)]

                def _hl_status(row):
                    return (['background-color: #ffe0e0'] if row.get('Status') == 'Shortage'
                            else ['']) * len(row)
                try:
                    st.dataframe(_view.astype(str).style.apply(_hl_status, axis=1),
                                 use_container_width=True, hide_index=True)
                except Exception:
                    st.dataframe(_view.astype(str), use_container_width=True, hide_index=True)
            st.info("කරුණාකර පහත Summary එක පරීක්ෂා කර Download කිරීමට පෙර Verify කරන්න.")

            cannot_rows = st.session_state.get('cannot_pick_rows', [])
            if cannot_rows:
                cp_df = pd.DataFrame(cannot_rows)
                st.divider()
                st.markdown("### ⚠️ Pick කරන්න නොහැකි Pallets — හේතු සහිතව")
                st.caption(f"Pick නොවූ හෝ Shortage ඇති UPC {cp_df['UPC'].nunique()} ක, Pallet {len(cp_df)} ක් සඳහා:")

                def highlight_reason(row):
                    if '✅' in str(row.get('Reason', '')): return ['background-color: #fff3cd'] * len(row)
                    elif '🔴' in str(row.get('Reason', '')): return ['background-color: #ffe0e0'] * len(row)
                    elif '⚠️' in str(row.get('Reason', '')): return ['background-color: #fff8e1'] * len(row)
                    elif '❌' in str(row.get('Reason', '')): return ['background-color: #fce4ec'] * len(row)
                    return [''] * len(row)

                try:
                    st.dataframe(cp_df.style.apply(highlight_reason, axis=1), use_container_width=True, hide_index=True)
                except:
                    st.dataframe(cp_df.astype(str), use_container_width=True, hide_index=True)

                out_cp = io.BytesIO()
                with pd.ExcelWriter(out_cp, engine='xlsxwriter') as writer:
                    cp_df.to_excel(writer, sheet_name='Cannot_Pick', index=False)
                st.download_button("⬇️ Download Cannot-Pick Report", data=out_cp.getvalue(),
                    file_name=f"Cannot_Pick_{st.session_state['batch_id']}.xlsx",
                    mime="application/vnd.ms-excel")

            verify_check = st.checkbox("✅ මම Customer Requirement එක සහ Picked Data නිවැරදිදැයි පරීක්ෂා කළෙමි.")
            if verify_check:
                st.download_button("⬇️ Download Verified Processed Report",
                    data=st.session_state['processed_excel'],
                    file_name=f"WMS_{st.session_state['batch_id']}.xlsx",
                    mime="application/vnd.ms-excel", use_container_width=True)
                show_confetti()

    # ==========================================================================
    # TAB 2: DASHBOARD & TRACKING
    # ==========================================================================
    elif choice == "📊 Dashboard & Tracking":
        st.title("📊 Load Tracking & Dashboard")

        col_t1, col_t2 = st.columns([5, 1])
        col_t1.caption("⚡ දත්ත cache වේ (5 min) — වෙනත් user කෙනෙක් දැම්ම අලුත්ම දත්ත සඳහා **🔄 Refresh** click කරන්න.")
        if col_t2.button("🔄 Refresh", use_container_width=True):
            DBManager.invalidate()
            st.rerun()

        # ── Summary metrics (lightweight) ──────────────────────────────────────
        hist_df = DBManager.read_table("load_history")

        total_loads      = hist_df['Generated Load ID'].nunique() if not hist_df.empty and 'Generated Load ID' in hist_df.columns else 0
        total_picks      = DBManager.count_rows("master_pick_data")
        pending_loads    = len(hist_df[hist_df['Pick Status'].astype(str) == 'Pending'])    if not hist_df.empty and 'Pick Status' in hist_df.columns else 0
        processing_loads = len(hist_df[hist_df['Pick Status'].astype(str) == 'Processing']) if not hist_df.empty and 'Pick Status' in hist_df.columns else 0

        m1, m2, m3, m4 = st.columns(4)
        m1.metric("Total Load IDs",   total_loads)
        m2.metric("Total Picks Made", total_picks)
        m3.metric("Pending Loads",    pending_loads)
        m4.metric("Processing Loads", processing_loads)

        st.divider()

        # ══════════════════════════════════════════════════════════════════════
        # 🔍 UNIVERSAL SEARCH — ඕනෑම data එකක් දාන්න (Load ID / SO / Pallet /
        # Order NO / Country / Invoice / GRN / Lot / Vendor / Batch ... ඕනෑම එකක්)
        # සියලු tables හරහා search කර ඒ ට අදාළ හැම record එකක්ම ගෙනෙයි.
        # ══════════════════════════════════════════════════════════════════════
        st.subheader("🔍 Universal Search")
        st.caption("ඕනෑම දත්තයක් type කරන්න — Load ID, SO Number, Pallet, Order NO, Country, "
                   "Invoice, GRN, Lot Number, Vendor, Batch ID... system එකේ සියලු tables හරහා "
                   "අදාළ හැම record එකක්ම ලැබේ.")

        s_c1, s_c2 = st.columns([4, 1])
        search_term = s_c1.text_input("🔍 Search:", key="uni_search_term",
                                      placeholder="උදා: SO-25747-S-002  |  2015600561-P0012  |  HAT52204  |  Australia")
        match_mode = s_c2.selectbox("Match", ["Contains", "Exact"], key="uni_search_mode")

        SEARCH_TABLES = [
            ("📦 Pick Data",        "master_pick_data"),
            ("🧩 Partial Data",     "master_partial_data"),
            ("🚚 Load History",     "load_history"),
            ("📉 Summary/Variance", "summary_data"),
            ("🩹 Damage Items",     "damage_items"),
            ("📋 Inventory Status", "inventory_status"),
        ]

        if search_term and str(search_term).strip():
            term = str(search_term).strip()
            results = {}

            with st.spinner(f"🔍 '{term}' සොයමින්... (සියලු tables)"):
                for label, tbl in SEARCH_TABLES:
                    try:
                        df = DBManager.read_table(tbl)
                    except Exception:
                        df = pd.DataFrame()
                    if df.empty:
                        continue
                    # ── ඕනෑම column එකක match වුනත් row එක ගනී ──
                    # 🐛 FIX: df.apply(lambda col: col.str...) — duplicate column
                    # names තිබුනොත් col එක Series නොව DataFrame වන නිසා .str crash
                    # වෙනවා. දැන් position අනුව column එකින් එක check කරයි.
                    mask = pd.Series(False, index=df.index)
                    for ci in range(df.shape[1]):
                        col_s = df.iloc[:, ci].astype(str)
                        if match_mode == "Exact":
                            mask |= (col_s.str.strip().str.lower() == term.lower())
                        else:
                            mask |= col_s.str.contains(re.escape(term), case=False, na=False)
                    hit = df[mask].reset_index(drop=True)
                    if not hit.empty:
                        results[label] = hit

            total_hits = sum(len(v) for v in results.values())

            if total_hits == 0:
                st.warning(f"❌ '{term}' සඳහා කිසිදු record එකක් හමු නොවීය.")
            else:
                st.success(f"✅ **{total_hits}** records හමු විය — tables **{len(results)}** ක.")

                # ── Quick hit-count strip ──
                hc = st.columns(len(results))
                for i, (label, df_hit) in enumerate(results.items()):
                    hc[i].metric(label, len(df_hit))

                # ── Result tabs ──
                tab_labels = [f"{lbl} ({len(df_hit)})" for lbl, df_hit in results.items()]
                res_tabs = st.tabs(tab_labels + ["⬇️ Download All"])

                for tab, (label, df_hit) in zip(res_tabs[:-1], results.items()):
                    with tab:
                        st.dataframe(df_hit.astype(str), use_container_width=True, height=420)
                        # ── numeric quick totals if present ──
                        qty_cols = [c for c in df_hit.columns
                                    if str(c).strip().lower() in
                                    ('actual qty', 'pick quantity', 'partial qty', 'allocated',
                                     'ats', 'picked', 'requested', 'variance', 'balance qty')]
                        if qty_cols:
                            tcols = st.columns(min(len(qty_cols), 5))
                            for i, qc in enumerate(qty_cols[:5]):
                                tot = pd.to_numeric(df_hit[qc], errors='coerce').fillna(0).sum()
                                tcols[i].metric(f"Σ {qc}", f"{tot:,.0f}")

                with res_tabs[-1]:
                    out_uni = io.BytesIO()
                    with pd.ExcelWriter(out_uni, engine='xlsxwriter') as writer:
                        wb_u = writer.book
                        hdr_u = wb_u.add_format({'bold': True, 'bg_color': '#1a1a1a',
                                                 'font_color': '#fff', 'border': 1, 'font_size': 10})
                        for label, df_hit in results.items():
                            sheet = re.sub(r'[^A-Za-z0-9 _]', '', label).strip()[:28] or "Sheet"
                            df_hit.to_excel(writer, sheet_name=sheet, index=False)
                            ws_u = writer.sheets[sheet]
                            for ci, cn in enumerate(df_hit.columns):
                                ws_u.write(0, ci, str(cn), hdr_u)
                                ws_u.set_column(ci, ci, 16)
                            ws_u.freeze_panes(1, 0)
                    safe_term = re.sub(r'[^A-Za-z0-9_-]', '_', term)[:40]
                    st.download_button(f"⬇️ Download Search Results — {term}",
                        data=out_uni.getvalue(),
                        file_name=f"Search_{safe_term}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.xlsx",
                        mime="application/vnd.ms-excel", use_container_width=True, type="primary")
                    st.caption(f"Tables {len(results)} ක records {total_hits} ක් — sheet එකකට table එකක්.")
        else:
            st.info("👆 උඩ box එකේ ඕනෑම දත්තයක් type කරන්න — ඒ ට අදාළ සියලු records ලැබේ.")

        # ══════════════════════════════════════════════════════════════════════
        # 🚚 Load Status Update (compact)
        # ══════════════════════════════════════════════════════════════════════
        st.divider()
        with st.expander("🚚 Load Status Update", expanded=False):
            if hist_df.empty or 'Generated Load ID' not in hist_df.columns:
                st.info("Load records නොමැත.")
            else:
                STATUS_OPTIONS = ["Pending", "PL Pending", "Processing", "Completed", "Cancelled"]
                active_hist = hist_df[~hist_df['Pick Status'].astype(str).isin(['Cancelled', 'Completed'])] \
                    if 'Pick Status' in hist_df.columns else hist_df
                show_all_loads = st.checkbox("Completed / Cancelled ද පෙන්වන්න", value=False, key="ls_show_all")
                pool = hist_df if show_all_loads else active_hist
                lid_list = pool['Generated Load ID'].dropna().astype(str).unique().tolist()

                if not lid_list:
                    st.info("සියලු Loads Completed හෝ Cancelled වී ඇත.")
                else:
                    ls1, ls2, ls3 = st.columns([3, 2, 1])
                    sel_lid = ls1.selectbox("Load ID:", sorted(lid_list, reverse=True), key="ls_lid")
                    cur_rows = pool[pool['Generated Load ID'].astype(str) == str(sel_lid)]
                    cur_status = str(cur_rows.iloc[0].get('Pick Status', 'Pending')) if not cur_rows.empty else 'Pending'
                    safe_idx = STATUS_OPTIONS.index(cur_status) if cur_status in STATUS_OPTIONS else 0
                    new_status = ls2.selectbox("New Status:", STATUS_OPTIONS, index=safe_idx, key="ls_status")

                    if not cur_rows.empty:
                        r0 = cur_rows.iloc[0]
                        st.caption(f"**SO:** {r0.get('SO Number','-')} &nbsp;|&nbsp; "
                                   f"**Country:** {r0.get('Country Name','-')} &nbsp;|&nbsp; "
                                   f"**Ship:** {r0.get('SHIP MODE','-')} &nbsp;|&nbsp; "
                                   f"**Current:** `{cur_status}`")

                    if ls3.button("💾 Save", key="ls_save", use_container_width=True, type="primary"):
                        try:
                            ok = DBManager.update_cell("load_history", "Generated Load ID",
                                                       str(sel_lid), "Pick Status", new_status)
                            if ok and new_status == "Cancelled":
                                mpd = DBManager.read_table("master_pick_data")
                                lid_col = next((c for c in mpd.columns if str(c).strip().lower() == 'load id'), None)
                                # 🐛 FIX: overwrite එක fail වුනත් "deleted" කියලා
                                # පෙන්නුවා. දැන් ඇත්තටම මොකද වුනේ කියලා කියයි.
                                purged = True
                                if not mpd.empty and lid_col:
                                    filtered_mpd = mpd[mpd[lid_col].astype(str).str.strip() != str(sel_lid).strip()]
                                    if len(filtered_mpd) != len(mpd):
                                        purged = DBManager._overwrite_table("master_pick_data", filtered_mpd)
                                if purged:
                                    st.success(f"✅ {sel_lid} → Cancelled | Master_Pick_Data records deleted.")
                                else:
                                    st.error(f"⚠️ {sel_lid} → Cancelled, නමුත් Master_Pick_Data "
                                             "records delete වුනේ නෑ.")
                            elif ok:
                                st.success(f"✅ {sel_lid} → {new_status}")
                            st.rerun()
                        except Exception as ex:
                            st.error(f"Update error: {ex}")


    # ==========================================================================
    # TAB 3: INVENTORY DETAILS REPORT
    # ==========================================================================
    elif choice == "📋 Inventory Details Report":
        st.title("📋 Inventory Details Report")

        st.info(
            "**නව Logic Flow** — Inventory Report එකේ **Location Id** අනුව බෙදයි:\n\n"
            "• **SC20** = Pick කරපු Stock → **Logic 1** (License Plate Contents report එකෙන් Order NO)\n"
            "• **HKA** = Allocated කරපු Stock → **Logic 2** (master_pick_data) → **Logic 3** (master_partial_data)\n"
            "• **Damage** pallets → **Logic 4** (system එකේ logic එකම)\n"
            "• අනිත් ඔක්කොම → **Logic 5** (ATS)"
        )

        # ══════════════════════════════════════════════════════════════════════
        # UPLOADS — Inventory Report + License Plate Contents Report
        # ══════════════════════════════════════════════════════════════════════
        up_c1, up_c2 = st.columns(2)
        inv_report_file = up_c1.file_uploader(
            "1️⃣ Upload Inventory Report", type=['csv', 'xlsx'], key="inv_report_uploader")
        lpc_file = up_c2.file_uploader(
            "2️⃣ Upload License Plate Contents Report", type=['csv', 'xlsx'], key="lpc_uploader")

        if lpc_file is None:
            up_c2.caption("⚠️ SC20 (Logic 1) සඳහා මෙය අවශ්‍යයි — නැත්නම් SC20 rows unmatched වේ.")

        with st.expander("🗄️ inventory_status table setup / schema check", expanded=False):
            st.caption("Supabase එකේ මෙම table එක නැත්නම්, මෙම SQL එක එක් වරක් run කරන්න:")
            st.code(INVENTORY_STATUS_TABLE_SQL, language="sql")

            st.markdown("---")
            st.caption("දැනට DB එකේ මොන columns තියෙනවද කියලා check කරන්න:")
            if st.button("🔎 Check inventory_status schema", key="chk_invstatus_schema"):
                want = list(INVSTATUS_COL_MAP.values())
                valid, missing = DBManager._filter_valid_columns("inventory_status", want)
                if not missing:
                    st.success(f"✅ සියලු columns **{len(valid)}** ම තියෙනවා — schema OK.")
                else:
                    st.error(f"❌ නැති columns **{len(missing)}**: {', '.join(missing)}")
                    st.caption("Supabase → SQL Editor එකේ මේක run කරන්න:")
                    st.code(
                        "\n".join(
                            f"ALTER TABLE inventory_status ADD COLUMN IF NOT EXISTS "
                            f"{c} {MISSING_COL_TYPES.get(c, 'text')};" for c in missing
                        ) + "\n\n-- PostgREST schema cache එක refresh කරයි:\n"
                            "NOTIFY pgrst, 'reload schema';",
                        language="sql")

        with st.expander("📂 Master Data CSV Override (Supabase connect නැත්නම්)", expanded=False):
            st.caption("Supabase ඇත්නම් upload නොකළත් හරි. CSV upload කළොත් ඒ data priority ලැබේ.")
            col_csv1, col_csv2 = st.columns(2)
            col_csv3, col_csv4 = st.columns(2)
            csv_pick_file    = col_csv1.file_uploader("master_pick_data CSV",    type=['csv'], key="fmt_csv_pick")
            csv_partial_file = col_csv2.file_uploader("master_partial_data CSV", type=['csv'], key="fmt_csv_partial")
            csv_damage_file  = col_csv3.file_uploader("damage_items CSV",        type=['csv'], key="fmt_csv_damage")
            csv_vendor_file  = col_csv4.file_uploader("vendor_maintain CSV",     type=['csv'], key="fmt_csv_vendor")

        opt_c1, opt_c2 = st.columns(2)
        save_to_db = opt_c1.checkbox(
            "💾 inventory_status DB එකට save කරන්න (clear → insert)", value=True, key="fmt_save_db")
        use_pending_picks = opt_c1.checkbox(
            "🕒 System එකෙන් pick කළ, Körber එකේ තවම allocate නොවූ pallets (SC20/HKA නොවන location) "
            "ATS නොකර Allocated ලෙස පෙන්වන්න (Logic 2b)", value=True, key="fmt_pending_picks",
            help="master_pick_data එකේ active picks — Location එක තවම U0x / TMP / SB වගේ storage එකක් "
                 "වුනත් Order NO + Allocated qty පෙන්වයි. ඉතුරු qty එක ATS.")
        loc_sc20 = opt_c2.text_input("SC20 / HKA Location codes", value="SC20,HKA",
                                     key="loc_codes",
                                     help="Pick location, Allocated location — comma වලින් වෙන් කරන්න").strip()
        _loc_parts = [p.strip().upper() for p in loc_sc20.split(',') if p.strip()]
        LOC_PICK  = _loc_parts[0] if len(_loc_parts) > 0 else 'SC20'
        LOC_ALLOC = _loc_parts[1] if len(_loc_parts) > 1 else 'HKA'

        if inv_report_file:
            if st.button("📊 Generate Inventory Details Report", type="primary",
                         use_container_width=True, key="gen_inv_rpt"):
                with st.spinner("Inventory process කරමින්..."):

                    # ════════════════════════════════════════════════════════════
                    # Helpers
                    # ════════════════════════════════════════════════════════════
                    def _is_blank(v):
                        return sv(v) == ''          # 🐛 FIX: '<NA>' / 'NaT' ද cover වේ

                    def _to_num(v):
                        n = pd.to_numeric(v, errors='coerce')
                        return 0.0 if pd.isna(n) else float(n)

                    def _qkey(v):
                        return round(_to_num(v), 6)

                    def _load_any(uploaded_file):
                        uploaded_file.seek(0)
                        if uploaded_file.name.lower().endswith('.csv'):
                            return pd.read_csv(uploaded_file, keep_default_na=False, na_values=[''])
                        return pd.read_excel(uploaded_file, keep_default_na=False, na_values=[''])

                    def _load_csv_rev(uploaded_file, rev_map):
                        try:
                            uploaded_file.seek(0)
                            df = pd.read_csv(uploaded_file)
                            df.drop(columns=[c for c in ['id', 'created_at'] if c in df.columns],
                                    inplace=True, errors='ignore')
                            df.rename(columns=rev_map, inplace=True)
                            return df
                        except Exception as _e:
                            st.warning(f"CSV read error: {_e}")
                            return pd.DataFrame()

                    def _col(df, name, default=None):
                        lc = {str(c).strip().lower(): str(c) for c in df.columns}
                        return lc.get(name.strip().lower(), default)

                    # ════════════════════════════════════════════════════════════
                    # STEP 1 — Read uploaded Inventory Report
                    # ════════════════════════════════════════════════════════════
                    inv_data = _load_any(inv_report_file)
                    inv_data.columns = [str(c).strip() for c in inv_data.columns]
                    _inv_lc = {c.lower(): c for c in inv_data.columns}

                    def _icol(name):
                        return _inv_lc.get(name.strip().lower())

                    _C_PALLET = _icol('pallet')
                    _C_AQTY   = _icol('actual qty')
                    _C_LOC    = _icol('location id')

                    if _C_PALLET is None or _C_AQTY is None:
                        st.error("❌ Inventory file එකේ 'Pallet' සහ 'Actual Qty' columns තිබිය යුතුය.")
                        st.stop()
                    if _C_LOC is None:
                        st.error("❌ Inventory file එකේ 'Location Id' column එක තිබිය යුතුය "
                                 f"({LOC_PICK} / {LOC_ALLOC} වෙන් කරන්න බැහැ).")
                        st.stop()

                    # ════════════════════════════════════════════════════════════
                    # STEP 2 — Read License Plate Contents report  [Logic 1 source]
                    #   Allocation → 'HKEFL-' අයින් කළාම = Order NO
                    #   License Plate = Pallet
                    # ════════════════════════════════════════════════════════════
                    lp_by_plate = {}      # plate → [ {order, qty} ]  (LP file order)
                    lp_rows_n = 0
                    if lpc_file is not None:
                        try:
                            lp_data = _load_any(lpc_file)
                            lp_data.columns = [str(c).strip() for c in lp_data.columns]
                            _L_PLATE = _col(lp_data, 'license plate')
                            _L_ALLOC = _col(lp_data, 'allocation')
                            _L_QTY   = _col(lp_data, 'quantity')
                            if _L_PLATE is None or _L_ALLOC is None:
                                st.error("❌ License Plate Contents file එකේ 'License Plate' සහ "
                                         "'Allocation' columns තිබිය යුතුය.")
                                st.stop()
                            for _, lr in lp_data.iterrows():
                                plate = sv(lr.get(_L_PLATE, ''))
                                if not plate:
                                    continue
                                alloc = sv(lr.get(_L_ALLOC, ''))
                                # ── 'HKEFL-' කොටස අයින් කරලා Order NO ගන්නවා ──
                                order_no = re.sub(r'^\s*HKEFL\s*-\s*', '', alloc, flags=re.IGNORECASE).strip()
                                lp_by_plate.setdefault(plate, []).append({
                                    'order': order_no,
                                    'qty':   _to_num(lr.get(_L_QTY, 0)) if _L_QTY else 0.0,
                                })
                                lp_rows_n += 1
                            st.caption(f"✅ License Plate Contents: **{lp_rows_n}** rows | "
                                       f"unique plates: **{len(lp_by_plate)}**")
                        except Exception as _lpe:
                            st.warning(f"⚠️ License Plate Contents read error: {_lpe}")

                    # ════════════════════════════════════════════════════════════
                    # STEP 3 — Load master data (DB or CSV override)
                    # ════════════════════════════════════════════════════════════
                    if csv_pick_file:
                        mpd_df = _load_csv_rev(csv_pick_file, PICK_COL_MAP_REV)
                        st.info("ℹ️ master_pick_data: CSV use කරයි")
                    else:
                        try:    mpd_df = DBManager.read_table("master_pick_data")
                        except: mpd_df = pd.DataFrame()

                    if csv_partial_file:
                        part_df = _load_csv_rev(csv_partial_file, PARTIAL_COL_MAP_REV)
                        st.info("ℹ️ master_partial_data: CSV use කරයි")
                    else:
                        try:    part_df = DBManager.read_table("master_partial_data")
                        except: part_df = pd.DataFrame()

                    if csv_damage_file:
                        dmg_df = _load_csv_rev(csv_damage_file, DAMAGE_COL_MAP_REV)
                        st.info("ℹ️ damage_items: CSV use කරයි")
                    else:
                        try:    dmg_df = DBManager.read_table("damage_items")
                        except: dmg_df = pd.DataFrame()

                    if csv_vendor_file:
                        vendor_df = _load_csv_rev(csv_vendor_file, VENDOR_COL_MAP_REV)
                        st.info("ℹ️ vendor_maintain: CSV use කරයි")
                    else:
                        try:    vendor_df = DBManager.read_table("vendor_maintain")
                        except: vendor_df = pd.DataFrame()

                    try:    hist_lookup_df = DBManager.read_table("load_history")
                    except: hist_lookup_df = pd.DataFrame()

                    # ════════════════════════════════════════════════════════════
                    # STEP 4 — Build lookup maps
                    #   ⚠️ අලුත් data එකේ ඉදන් පරණ data එකට → .iloc[::-1] (reverse)
                    # ════════════════════════════════════════════════════════════

                    # ── [Logic 2] master_pick_data: (pallet, actual_qty) → queue of records ──
                    mpd_pool = {}
                    if not mpd_df.empty:
                        mp_p = _col(mpd_df, 'pallet', 'Pallet')
                        mp_q = _col(mpd_df, 'actual qty', 'Actual Qty')
                        mp_c = _col(mpd_df, 'country name', 'Country Name')
                        mp_o = _col(mpd_df, 'generated load id', 'Generated Load ID')
                        for _, r in mpd_df.iloc[::-1].iterrows():          # NEW → OLD
                            pal = sv(r.get(mp_p, ''))
                            if not pal:
                                continue
                            mpd_pool.setdefault((pal, _qkey(r.get(mp_q, 0))), []).append({
                                'country': sv(r.get(mp_c, '')),
                                'order':   sv(r.get(mp_o, '')),
                            })

                    # ── [Logic 2b] master_pick_data: pallet → pending picks (Körber එකේ තවම allocate නැති) ──
                    mpd_by_pallet = {}
                    if use_pending_picks and not mpd_df.empty:
                        _bp = _col(mpd_df, 'pallet', 'Pallet')
                        _bq = _col(mpd_df, 'actual qty', 'Actual Qty')
                        _bc = _col(mpd_df, 'country name', 'Country Name')
                        _bo = _col(mpd_df, 'generated load id', 'Generated Load ID')
                        _bb = _col(mpd_df, 'batch id', 'Batch ID')
                        for _, r in mpd_df.iloc[::-1].iterrows():          # NEW → OLD
                            pal = sv(r.get(_bp, ''))
                            q = _to_num(r.get(_bq, 0))
                            if pal and q > 0:
                                mpd_by_pallet.setdefault(pal, []).append({
                                    'order': sv(r.get(_bo, '')), 'country': sv(r.get(_bc, '')),
                                    'batch': sv(r.get(_bb, '')) if _bb else '', 'qty': q,
                                })

                    # ── [Logic 3] master_partial_data: (gen_pallet_id, partial_qty) → queue ──
                    part_pool = {}
                    if not part_df.empty:
                        pg  = _col(part_df, 'gen pallet id', 'Gen Pallet ID')
                        pq  = _col(part_df, 'partial qty', 'Partial Qty')
                        pc  = _col(part_df, 'country name', 'Country Name')
                        po  = _col(part_df, 'load id', 'Load ID')
                        pi  = _col(part_df, 'invoice number', 'Invoice Number')
                        pgr = _col(part_df, 'grn number', 'Grn Number')
                        pv  = _col(part_df, 'vendor name', 'Vendor Name')
                        for _, r in part_df.iloc[::-1].iterrows():         # NEW → OLD
                            gpal = sv(r.get(pg, ''))
                            if not gpal:
                                continue
                            part_pool.setdefault((gpal, _qkey(r.get(pq, 0))), []).append({
                                'country': sv(r.get(pc, '')),
                                'order':   sv(r.get(po, '')),
                                'invoice': sv(r.get(pi, '')) if pi else '',
                                'grn':     sv(r.get(pgr, '')) if pgr else '',
                                'vendor':  sv(r.get(pv, '')) if pv else '',
                            })

                    # ── Order NO → Country lookup (Logic 1 Destination Country) ──
                    #    load_history → master_pick_data → master_partial_data
                    order_country = {}

                    def _reg_order_country(order_v, country_v):
                        o, c = sv(order_v), sv(country_v)
                        if o and c:
                            order_country.setdefault(o.upper(), c)

                    if not part_df.empty:
                        _po = _col(part_df, 'load id', 'Load ID')
                        _pc = _col(part_df, 'country name', 'Country Name')
                        for _, r in part_df.iterrows():
                            _reg_order_country(r.get(_po, ''), r.get(_pc, ''))
                    if not mpd_df.empty:
                        _mo = _col(mpd_df, 'generated load id', 'Generated Load ID')
                        _mc = _col(mpd_df, 'country name', 'Country Name')
                        for _, r in mpd_df.iterrows():
                            _reg_order_country(r.get(_mo, ''), r.get(_mc, ''))
                    if not hist_lookup_df.empty:
                        _ho = _col(hist_lookup_df, 'generated load id', 'Generated Load ID')
                        _hc = _col(hist_lookup_df, 'country name', 'Country Name')
                        for _, r in hist_lookup_df.iterrows():
                            _reg_order_country(r.get(_ho, ''), r.get(_hc, ''))

                    def lookup_country(order_no):
                        o = str(order_no).strip().upper()
                        if not o:
                            return ''
                        if o in order_country:
                            return order_country[o]
                        # trailing letter variant (e.g. SO-26372-S-007A → SO-26372-S-007)
                        o2 = re.sub(r'[A-Z]$', '', o)
                        return order_country.get(o2, '')

                    # ── [Logic 4] Damage maps — system එකේ logic එකම ──
                    damage_qty = {}
                    damage_pallets = set()
                    damage_remarks = []
                    if not dmg_df.empty and 'Pallet' in dmg_df.columns:
                        _d = dmg_df.copy()
                        _d['_pal'] = _d['Pallet'].astype(str).str.strip()
                        _d['_rmk'] = _d['Remark'].astype(str).str.strip() if 'Remark' in _d.columns else 'QC Repair'
                        _d['_q']   = pd.to_numeric(_d.get('Actual Qty', 0), errors='coerce').fillna(0)
                        _d.loc[_d['_rmk'].isin(['', 'nan', 'None']), '_rmk'] = 'QC Repair'
                        damage_remarks = sorted(_d['_rmk'].unique().tolist())
                        for (p, rmk), q in _d.groupby(['_pal', '_rmk'])['_q'].sum().items():
                            damage_qty[(p, rmk)] = q
                        damage_pallets = set(_d['_pal'])
                    if not damage_remarks:
                        damage_remarks = ['QC Repair']
                    # 🐛 FIX: damage remark එකක් report column එකක නමට සමාන නම්
                    # (උදා: remark = "ATS" හෝ "Remark") report_cols එකේ duplicate
                    # column හැදිලා Excel export එක කැඩෙනවා. ඒවා rename කරයි.
                    _reserved = {h.lower() for h in ['Vendor Name', 'Invoice Number', 'Fifo Date',
                                 'Grn Number', 'Client So', 'Pallet', 'Supplier Hu', 'Supplier',
                                 'Lot Number', 'Style', 'Color', 'Size', 'Client So 2',
                                 'Inventory Type', 'Location Id', 'Actual Qty', 'Pick Quantity',
                                 'Allocated', 'Destination Country', 'Order NO', 'ATS', 'COO',
                                 'Remark', 'Status', 'Row Order', 'Balance Qty']}
                    _seen_rmk, _fixed_remarks, _rmk_alias = set(), [], {}
                    for _rk in damage_remarks:
                        _new = _rk
                        while _new.lower() in _reserved or _new.lower() in _seen_rmk:
                            _new = f"{_new} (Damage)"
                        _seen_rmk.add(_new.lower())
                        _fixed_remarks.append(_new)
                        _rmk_alias[_rk] = _new
                    if _fixed_remarks != damage_remarks:
                        st.warning("⚠️ Damage remark නමක් report column එකකට ගැටෙනවා — "
                                   f"rename කළා: {[f'{k} → {v}' for k, v in _rmk_alias.items() if k != v]}")
                        damage_qty = {(p, _rmk_alias.get(rk, rk)): q for (p, rk), q in damage_qty.items()}
                        damage_remarks = _fixed_remarks

                    # ── Vendor → Country map (COO) ──
                    vendor_country = {}
                    if not vendor_df.empty and 'Vendor Name' in vendor_df.columns and 'Country' in vendor_df.columns:
                        for v, c in zip(vendor_df['Vendor Name'], vendor_df['Country']):
                            if sv(v) and sv(c):
                                vendor_country[sv(v).lower()] = sv(c)

                    # ════════════════════════════════════════════════════════════
                    # STEP 5 — Row builder
                    # ════════════════════════════════════════════════════════════
                    BASE_HEADERS = ['Vendor Name', 'Invoice Number', 'Fifo Date', 'Grn Number',
                                    'Client So', 'Pallet', 'Supplier Hu', 'Supplier', 'Lot Number',
                                    'Style', 'Color', 'Size', 'Client So 2', 'Inventory Type',
                                    'Location Id', 'Actual Qty']

                    def base_row(inv_row, pallet=None, actual_qty=None):
                        row = {}
                        for h in BASE_HEADERS:
                            # 🐛 FIX: sv() හරහා — '<NA>'/'NaT'/'nan' report එකට යන්නේ නෑ
                            if h == 'Pallet':
                                row[h] = pallet if pallet is not None else sv(inv_row.get(_C_PALLET, ''))
                            elif h == 'Actual Qty':
                                row[h] = actual_qty if actual_qty is not None else _to_num(inv_row.get(_C_AQTY, 0))
                            elif h == 'Client So 2':
                                cs = _icol('client so')
                                row[h] = sv(inv_row.get(cs, '')) if cs else ''
                            elif h == 'Location Id':
                                row[h] = sv(inv_row.get(_C_LOC, ''))
                            else:
                                src = _icol(h)
                                row[h] = sv(inv_row.get(src, '')) if src else ''
                        row['Pick Quantity'] = ''
                        row['Allocated'] = ''
                        row['Destination Country'] = ''
                        row['Order NO'] = ''
                        row['ATS'] = ''
                        row['COO'] = ''
                        row['Remark'] = ''
                        for rmk in damage_remarks:
                            row[rmk] = ''
                        row['Status'] = ''
                        row['_src_pallet'] = sv(inv_row.get(_C_PALLET, ''))
                        row['_logic'] = ''
                        return row

                    def set_coo(row):
                        vn = str(row.get('Vendor Name', '')).strip()
                        row['COO'] = vendor_country.get(vn.lower(), '') if vn else ''

                    out_rows = []
                    cnt = {'L1': 0, 'L1x': 0, 'L2': 0, 'L2b': 0, 'L3': 0, 'L3x': 0, 'L4': 0, 'L5': 0}

                    # ── අලුත් data එකේ ඉදන් පරණ data එකට: inventory reverse order ──
                    inv_records = list(inv_data.iterrows())[::-1]

                    # ════════════════════════════════════════════════════════════
                    # STEP 6 — Run Logic 1 → 5
                    # ════════════════════════════════════════════════════════════
                    for _, inv_row in inv_records:
                        pallet = sv(inv_row.get(_C_PALLET, ''))
                        aqty   = _to_num(inv_row.get(_C_AQTY, 0))
                        loc    = sv(inv_row.get(_C_LOC, '')).upper()

                        # ── LOGIC 4: Damage — system එකේ logic එකම, අනිත් logic වලින් අයින් ──
                        if pallet in damage_pallets:
                            r = base_row(inv_row)
                            for rmk in damage_remarks:
                                q = damage_qty.get((pallet, rmk), '')
                                r[rmk] = q if q != '' else ''
                            if all(_is_blank(r[rk]) for rk in damage_remarks):
                                r[damage_remarks[0]] = aqty
                            r['Status'] = 'D'
                            r['_logic'] = 'L4-Damage'
                            set_coo(r)
                            out_rows.append(r)
                            cnt['L4'] += 1
                            continue

                        # ══════════════════════════════════════════════════════
                        # LOGIC 1 — SC20 = Pick කරපු Stock
                        #   Order NO       ← License Plate Contents (Allocation − 'HKEFL-')
                        #   Pick Quantity  ← Actual Qty
                        #   Dest. Country  ← system DB (Order NO lookup)
                        # ══════════════════════════════════════════════════════
                        if loc == LOC_PICK:
                            r = base_row(inv_row)
                            r['Pick Quantity'] = aqty
                            entries = lp_by_plate.get(pallet)
                            if entries:
                                # qty match එකක් තියෙනවා නම් ඒක, නැත්නම් පළමු එක
                                pick_entry = next(
                                    (e for e in entries if _qkey(e['qty'] / 1000.0) == _qkey(aqty)),
                                    None) or next(
                                    (e for e in entries if _qkey(e['qty']) == _qkey(aqty)),
                                    None) or entries[0]
                                order_no = pick_entry['order']
                                r['Order NO'] = order_no
                                r['Destination Country'] = lookup_country(order_no)
                                r['Status'] = 'D'
                                r['_logic'] = 'L1-SC20'
                                if not r['Destination Country']:
                                    r['Remark'] = 'Country not found in DB'
                                cnt['L1'] += 1
                            else:
                                r['Remark'] = 'License Plate Contents එකේ නෑ (Order NO හමු නොවීය)'
                                r['_logic'] = 'L1-SC20-Unmatched'
                                cnt['L1x'] += 1
                            set_coo(r)
                            out_rows.append(r)
                            continue

                        # ══════════════════════════════════════════════════════
                        # LOGIC 2 / 3 — HKA = Allocated කරපු Stock
                        # ══════════════════════════════════════════════════════
                        if loc == LOC_ALLOC:
                            r = base_row(inv_row)
                            r['Allocated'] = aqty

                            # ── LOGIC 2: master_pick_data (pallet + actual_qty), NEW → OLD ──
                            key = (pallet, _qkey(aqty))
                            queue = mpd_pool.get(key)
                            if queue:
                                hit = queue.pop(0)                 # consume (එක record එකක් එක වතාවයි)
                                r['Order NO'] = hit['order']
                                r['Destination Country'] = hit['country'] or lookup_country(hit['order'])
                                r['Status'] = 'D'
                                r['_logic'] = 'L2-MPD'
                                cnt['L2'] += 1
                                set_coo(r)
                                out_rows.append(r)
                                continue

                            # ── LOGIC 3: master_partial_data (gen_pallet_id + partial_qty), NEW → OLD ──
                            pqueue = part_pool.get(key)
                            if pqueue:
                                hit = pqueue.pop(0)
                                r['Order NO'] = hit['order']
                                r['Destination Country'] = hit['country'] or lookup_country(hit['order'])
                                if _is_blank(r['Invoice Number']) and not _is_blank(hit['invoice']):
                                    r['Invoice Number'] = hit['invoice']
                                if _is_blank(r['Grn Number']) and not _is_blank(hit['grn']):
                                    r['Grn Number'] = hit['grn']
                                if _is_blank(r['Vendor Name']) and not _is_blank(hit['vendor']):
                                    r['Vendor Name'] = hit['vendor']
                                r['Status'] = 'D'
                                r['_logic'] = 'L3-Partial'
                                cnt['L3'] += 1
                                set_coo(r)
                                out_rows.append(r)
                                continue

                            # ── LOGIC 3 Unmatched → report එකට add + Remark ──
                            r['Remark'] = ('Unmatched — master_pick_data / master_partial_data '
                                           'දෙකේම Pallet + Qty match වුනේ නෑ')
                            r['_logic'] = 'L3-Unmatched'
                            cnt['L3x'] += 1
                            set_coo(r)
                            out_rows.append(r)
                            continue

                        # ══════════════════════════════════════════════════════
                        # LOGIC 2b — System එකෙන් pick කළා, Körber එකේ තවම allocate නෑ
                        #   (Location = U0x / TMP / SB ... , Load Id හිස්)
                        #   master_pick_data active picks → pick එකකට row එකක් (Allocated),
                        #   ඉතුරු qty එක ATS. Actual Qty total එක වෙනස් වෙන්නේ නෑ.
                        # ══════════════════════════════════════════════════════
                        pend = mpd_by_pallet.get(pallet)
                        if pend:
                            remaining = aqty
                            while pend and remaining > 1e-9:
                                hit = pend.pop(0)                  # consume NEW → OLD
                                take = min(hit['qty'], remaining)
                                r = base_row(inv_row, actual_qty=take)
                                r['Allocated'] = take
                                r['Order NO'] = hit['order']
                                r['Destination Country'] = hit['country'] or lookup_country(hit['order'])
                                r['Remark'] = (f"System Pick ({hit['batch'] or 'batch'}) — Körber එකේ තවම "
                                               f"allocate වෙලා නෑ (Location {sv(inv_row.get(_C_LOC, ''))})")
                                r['Status'] = 'D'
                                r['_logic'] = 'L2b-PendingPick'
                                cnt['L2b'] += 1
                                set_coo(r)
                                out_rows.append(r)
                                remaining = round(remaining - take, 6)
                            if remaining <= 1e-9:
                                continue
                            r = base_row(inv_row, actual_qty=remaining)
                            r['ATS'] = remaining
                            r['_logic'] = 'L5-ATS'
                            cnt['L5'] += 1
                            set_coo(r)
                            out_rows.append(r)
                            continue

                        # ══════════════════════════════════════════════════════
                        # LOGIC 5 — අනිත් ඔක්කොම → Actual Qty + ATS
                        # ══════════════════════════════════════════════════════
                        r = base_row(inv_row)
                        r['ATS'] = aqty
                        r['_logic'] = 'L5-ATS'
                        cnt['L5'] += 1
                        set_coo(r)
                        out_rows.append(r)

                    # ════════════════════════════════════════════════════════════
                    # STEP 6.5 — BLANK FILL
                    #   Invoice Number / Grn Number / Supplier Hu — nan හෝ blank නම්:
                    #     (A) Pallet එකෙන් → System DB එකේ ඕනෑම table එකකින්
                    #     (B) හම්බුනේ නැත්නම් → master_partial_data එකේ gen_pallet_id
                    #         එකෙන් match කරලා, ඒකට අදාළ මුල් Pallet එක අරගෙන, ඒකෙන්
                    #     (C) Fallback → '{base}-P0001' pattern එකෙන් base pallet derive
                    # ════════════════════════════════════════════════════════════
                    FILL_FIELDS = ['Invoice Number', 'Grn Number', 'Supplier Hu']

                    pallet_ref = {}     # pallet → {field: (value, source_table)}
                    gen_to_base = {}    # gen_pallet_id → මුල් Pallet

                    def _clean(v):
                        return sv(v)

                    def _find_col(df, name):
                        """app header ('Invoice Number') හෝ raw db name ('invoice_number') දෙකම."""
                        lc = {str(c).strip().lower(): str(c) for c in df.columns}
                        n = name.strip().lower()
                        return lc.get(n) or lc.get(n.replace(' ', '_'))

                    def _absorb_ref(df, source_name, pallet_cols=('Pallet',)):
                        """df එකෙන් pallet → invoice/grn/supplier_hu values pallet_ref එකට එකතු
                        කරයි. කලින් source එකකින් හම්බුන value එක override වෙන්නේ නෑ (first-win)."""
                        if df is None or df.empty:
                            return 0
                        f_cols = {f: _find_col(df, f) for f in FILL_FIELDS}
                        f_cols = {f: c for f, c in f_cols.items() if c}
                        if not f_cols:
                            return 0
                        p_cols = [c for c in (_find_col(df, pc) for pc in pallet_cols) if c]
                        if not p_cols:
                            return 0
                        added = 0
                        for _, r in df.iterrows():
                            vals = {f: _clean(r.get(c, '')) for f, c in f_cols.items()}
                            vals = {f: v for f, v in vals.items() if v}
                            if not vals:
                                continue
                            for pc in p_cols:
                                key = _clean(r.get(pc, ''))
                                if not key:
                                    continue
                                slot = pallet_ref.setdefault(key, {})
                                for f, v in vals.items():
                                    if f not in slot:
                                        slot[f] = (v, source_name)
                                        added += 1
                        return added

                    def _absorb_gen(df, source_name):
                        """gen_pallet_id → මුල් Pallet map එක."""
                        if df is None or df.empty:
                            return 0
                        gc = _find_col(df, 'Gen Pallet ID')
                        pc = _find_col(df, 'Pallet')
                        if not gc or not pc:
                            return 0
                        n = 0
                        for _, r in df.iterrows():
                            g, p = _clean(r.get(gc, '')), _clean(r.get(pc, ''))
                            if g and p and g != p and g not in gen_to_base:
                                gen_to_base[g] = p
                                n += 1
                        return n

                    ref_stats = {}
                    with st.spinner("🔎 Blank fill sources load කරමින්..."):
                        # ── Priority 1: upload කළ inventory එකේම අනිත් rows ──
                        ref_stats['Uploaded Inventory'] = _absorb_ref(inv_data, 'Uploaded Inventory')
                        # ── Priority 2: master_pick_data ──
                        ref_stats['master_pick_data'] = _absorb_ref(mpd_df, 'master_pick_data')
                        # ── Priority 3: master_partial_data (Pallet + Gen Pallet ID දෙකටම) ──
                        ref_stats['master_partial_data'] = _absorb_ref(
                            part_df, 'master_partial_data', pallet_cols=('Pallet', 'Gen Pallet ID'))
                        _absorb_gen(part_df, 'master_partial_data')
                        # ── Priority 4/5/6: old_history_master, old_history, inventory_status ──
                        for _tbl, _label in [("old_history_master", "old_history_master"),
                                             ("old_history",        "old_history"),
                                             ("inventory_status",   "inventory_status (prev run)")]:
                            try:
                                _df = DBManager.read_table(_tbl)
                            except Exception:
                                _df = pd.DataFrame()
                            pcols = ('Pallet', 'Gen Pallet ID') if _tbl == "old_history" else ('Pallet',)
                            ref_stats[_label] = _absorb_ref(_df, _label, pallet_cols=pcols)
                            if _tbl == "old_history":
                                _absorb_gen(_df, 'old_history')

                    _gen_pat = re.compile(r'^(.+)-P\d+$', re.IGNORECASE)

                    def _lookup_fill(pallet_key, field):
                        """(value, source) හෝ (None, None)."""
                        if not pallet_key:
                            return None, None
                        slot = pallet_ref.get(pallet_key)
                        if slot and field in slot:
                            return slot[field]
                        return None, None

                    fill_log = []
                    fill_counts = {'A-Pallet': 0, 'B-GenPallet': 0, 'C-Pattern': 0}

                    for r in out_rows:
                        need = [f for f in FILL_FIELDS if _is_blank(r.get(f))]
                        if not need:
                            continue
                        rep_pal = _clean(r.get('Pallet', ''))
                        src_pal = _clean(r.get('_src_pallet', ''))

                        for f in need:
                            val = src = None
                            stage = None

                            # ── (A) Pallet එකෙන් කෙලින්ම ──
                            for k in (rep_pal, src_pal):
                                if k:
                                    val, src = _lookup_fill(k, f)
                                    if val:
                                        stage = 'A-Pallet'
                                        break

                            # ── (B) gen_pallet_id → මුල් Pallet ──
                            if not val:
                                for k in (rep_pal, src_pal):
                                    base = gen_to_base.get(k) if k else None
                                    if base:
                                        val, src = _lookup_fill(base, f)
                                        if val:
                                            stage = 'B-GenPallet'
                                            src = f"{src} ← gen:{k}"
                                            break

                            # ── (C) '{base}-P0001' pattern එකෙන් base pallet derive ──
                            if not val:
                                for k in (rep_pal, src_pal):
                                    m = _gen_pat.match(k) if k else None
                                    if m:
                                        val, src = _lookup_fill(m.group(1), f)
                                        if val:
                                            stage = 'C-Pattern'
                                            src = f"{src} ← base:{m.group(1)}"
                                            break

                            if val:
                                r[f] = val
                                fill_counts[stage] = fill_counts.get(stage, 0) + 1
                                fill_log.append({
                                    'Pallet': rep_pal, 'Location Id': r.get('Location Id', ''),
                                    'Field': f, 'Filled Value': val,
                                    'Stage': stage, 'Source': src,
                                })

                    fill_total = sum(fill_counts.values())
                    still_blank = sum(1 for r in out_rows for f in FILL_FIELDS if _is_blank(r.get(f)))

                    if fill_total:
                        st.success(
                            f"🔎 Blank Fill: **{fill_total}** cells පිරෙව්වා "
                            f"(A·Pallet={fill_counts.get('A-Pallet',0)} · "
                            f"B·GenPallet={fill_counts.get('B-GenPallet',0)} · "
                            f"C·Pattern={fill_counts.get('C-Pattern',0)}) | තව blank: **{still_blank}**"
                        )
                    else:
                        st.info(f"🔎 Blank Fill: පිරෙව්වා 0 | blank cells: **{still_blank}** "
                                "(reference tables වල data නෑ විය හැක)")

                    fill_log_df = pd.DataFrame(fill_log)
                    with st.expander(f"🔎 Blank Fill විස්තර ({len(fill_log_df)} cells)", expanded=False):
                        st.caption("Reference sources — first-win priority: Uploaded Inventory → "
                                   "master_pick_data → master_partial_data → old_history_master → "
                                   "old_history → inventory_status")
                        rs = pd.DataFrame([{'Source Table': k, 'Reference Values Loaded': v}
                                           for k, v in ref_stats.items()])
                        st.dataframe(rs.astype(str), use_container_width=True)
                        if not fill_log_df.empty:
                            st.dataframe(fill_log_df.astype(str), use_container_width=True, height=280)
                    # ════════════════════════════════════════════════════════════
                    # STEP 7 — Build report dataframe
                    # ════════════════════════════════════════════════════════════
                    # process කරන්න rows නැත්නම් (Pallet/Actual Qty හිස් file එකක්)
                    # කලින් හිස් report එකක් + "Qty Match ✅" වගේ නොගැලපෙන
                    # metrics ටිකක් generate වුනා. දැන් පැහැදිලි error එකක් දෙයි.
                    if not out_rows:
                        st.error("❌ Inventory file එකේ process කරන්න පුළුවන් rows නෑ "
                                 "(Pallet / Actual Qty හිස්ද කියලා බලන්න).")
                        st.stop()

                    for i, r in enumerate(out_rows):
                        r['Row Order'] = i + 1

                    report_cols = (BASE_HEADERS
                                   + ['Pick Quantity', 'Allocated', 'Destination Country', 'Order NO']
                                   + damage_remarks + ['ATS', 'COO', 'Remark'])

                    fmt_df = pd.DataFrame(out_rows)
                    for c in report_cols:
                        if c not in fmt_df.columns:
                            fmt_df[c] = ''
                    fmt_df = fmt_df[fmt_df['Pallet'].map(sv) != ''].reset_index(drop=True)
                    report_df = fmt_df[report_cols].copy()

                    # ════════════════════════════════════════════════════════════
                    # STEP 8 — Save to inventory_status DB
                    # ════════════════════════════════════════════════════════════
                    if save_to_db:
                        db_df = fmt_df.copy()
                        if 'QC Repair' not in db_df.columns:
                            qc_total = pd.Series([0.0] * len(db_df))
                            for rmk in damage_remarks:
                                if rmk in db_df.columns:
                                    qc_total = qc_total + pd.to_numeric(db_df[rmk], errors='coerce').fillna(0)
                            db_df['QC Repair'] = qc_total.replace(0, '')
                        db_cols = [c for c in INVSTATUS_COL_MAP.keys() if c in db_df.columns]
                        db_out = db_df[db_cols].copy()
                        try:
                            ok = DBManager.replace_table("inventory_status", db_out)
                            if ok:
                                st.success(f"✅ inventory_status DB clear → **{len(db_out)}** rows save කළා.")
                            else:
                                # 🐛 FIX: කලින් replace_table() හැම විටම True return කළ නිසා
                                # save එක fail වුනත් "✅ save කළා" කියලා පෙන්නුවා.
                                st.error("❌ inventory_status save fail වුනා — උඩ error එක බලන්න. "
                                         "Report එක download කරගන්න පුළුවන්, නමුත් DB එක update වුනේ නෑ.")
                        except Exception as _dberr:
                            st.warning(f"⚠️ DB save skip කළා: {_dberr}")

                    # ════════════════════════════════════════════════════════════
                    # STEP 9 — Totals & metrics
                    # ════════════════════════════════════════════════════════════
                    inv_total_qty = pd.to_numeric(inv_data[_C_AQTY], errors='coerce').fillna(0).sum()
                    rpt_total_qty = pd.to_numeric(report_df['Actual Qty'], errors='coerce').fillna(0).sum()
                    total_pick  = pd.to_numeric(report_df['Pick Quantity'], errors='coerce').fillna(0).sum()
                    total_alloc = pd.to_numeric(report_df['Allocated'], errors='coerce').fillna(0).sum()
                    total_ats   = pd.to_numeric(report_df['ATS'], errors='coerce').fillna(0).sum()
                    total_dmg   = sum(pd.to_numeric(report_df[r], errors='coerce').fillna(0).sum()
                                      for r in damage_remarks if r in report_df.columns)
                    accounted   = total_pick + total_alloc + total_ats + total_dmg
                    qty_match   = abs(inv_total_qty - rpt_total_qty) < 0.01

                    sc1, sc2, sc3, sc4, sc5 = st.columns(5)
                    sc1.metric("Report Lines", len(report_df))
                    sc2.metric(f"Pick Qty ({LOC_PICK})", int(total_pick))
                    sc3.metric(f"Allocated ({LOC_ALLOC} + System Pick)", int(total_alloc))
                    sc4.metric("ATS Qty", int(total_ats))
                    sc5.metric("Damage Qty", int(total_dmg))

                    lc1, lc2, lc3, lc4, lc5 = st.columns(5)
                    lc1.metric("L1 · SC20 Picked", cnt['L1'], delta=f"-{cnt['L1x']} unmatched" if cnt['L1x'] else None,
                               delta_color="inverse")
                    lc2.metric("L2 · MPD Match", cnt['L2'])
                    lc3.metric("L3 · Partial Match", cnt['L3'], delta=f"-{cnt['L3x']} unmatched" if cnt['L3x'] else None,
                               delta_color="inverse")
                    lc4.metric("L4 · Damage", cnt['L4'])
                    lc5.metric("L5 · ATS", cnt['L5'])
                    if cnt['L2b']:
                        st.info(f"🕒 **Logic 2b:** System එකෙන් pick කළ, Körber එකේ තවම allocate නොවූ pick lines "
                                f"**{cnt['L2b']}** ක් — Allocated + Order NO සමඟ පෙන්වයි (Remark: 'System Pick …').")

                    if qty_match:
                        st.success(f"✅ Qty Match: Inventory({int(inv_total_qty)}) = Report({int(rpt_total_qty)})")
                    else:
                        st.warning(f"⚠️ Qty Mismatch: Inventory({int(inv_total_qty)}) ≠ Report({int(rpt_total_qty)}) "
                                   f"| Diff={int(inv_total_qty - rpt_total_qty)}")

                    d_count = int((fmt_df['Status'].astype(str).str.upper() == 'D').sum()) if 'Status' in fmt_df.columns else 0
                    st.info(f"🔖 Status = D : **{d_count}** rows | Status ≠ D : **{len(fmt_df) - d_count}** rows | "
                            f"Total Accounted: **{int(accounted)}** / {int(inv_total_qty)}")

                    # ════════════════════════════════════════════════════════════
                    # STEP 10 — Unmatched sheet (Logic 1 & Logic 3)
                    # ════════════════════════════════════════════════════════════
                    unmatched_df = fmt_df[fmt_df['_logic'].isin(['L1-SC20-Unmatched', 'L3-Unmatched'])] \
                        [['Pallet', 'Location Id', 'Actual Qty', 'Lot Number', 'Invoice Number',
                          'Grn Number', 'Vendor Name', 'Remark']].reset_index(drop=True) \
                        if '_logic' in fmt_df.columns else pd.DataFrame()

                    if unmatched_df.empty:
                        st.success("✅ Unmatched rows නෑ — සියලු SC20 / HKA rows match වුනා.")
                    else:
                        st.warning(f"⚠️ Unmatched: **{len(unmatched_df)}** rows (Unmatched sheet බලන්න).")
                        st.dataframe(unmatched_df.astype(str), use_container_width=True, height=240)

                    st.divider()
                    st.dataframe(report_df.astype(str), use_container_width=True, height=440)

                    # ════════════════════════════════════════════════════════════
                    # STEP 11 — Excel export
                    # ════════════════════════════════════════════════════════════
                    total_row = {}
                    for c in report_cols:
                        if c in (['Actual Qty', 'Pick Quantity', 'Allocated', 'ATS'] + damage_remarks):
                            total_row[c] = pd.to_numeric(report_df[c], errors='coerce').fillna(0).sum()
                        elif c == 'Vendor Name':
                            total_row[c] = 'TOTAL'
                        else:
                            total_row[c] = ''
                    report_with_total = pd.concat([report_df, pd.DataFrame([total_row])], ignore_index=True)

                    out_fmt = io.BytesIO()
                    with pd.ExcelWriter(out_fmt, engine='xlsxwriter') as writer:
                        report_with_total.to_excel(writer, sheet_name='Inventory_Details', index=False)
                        wb = writer.book
                        ws = writer.sheets['Inventory_Details']

                        hdr_xl   = wb.add_format({'bold': True, 'bg_color': '#1a1a1a', 'font_color': '#fff', 'border': 1, 'font_size': 10})
                        pick_xl  = wb.add_format({'bg_color': '#E8F5E9', 'border': 1, 'font_size': 10})
                        alloc_xl = wb.add_format({'bg_color': '#E3F2FD', 'border': 1, 'font_size': 10, 'bold': True})
                        dmg_xl   = wb.add_format({'bg_color': '#FFE0E0', 'border': 1, 'font_size': 10})
                        ats_xl   = wb.add_format({'bg_color': '#FFF3CD', 'border': 1, 'font_size': 10, 'bold': True})
                        vnd_xl   = wb.add_format({'bg_color': '#FFF9C4', 'border': 1, 'font_size': 10})
                        rmk_xl   = wb.add_format({'bg_color': '#FCE4EC', 'border': 1, 'font_size': 10, 'italic': True})
                        norm_xl  = wb.add_format({'border': 1, 'font_size': 10})
                        # ⚡ SPEED FIX: කලින් cell එකකට report_with_total.iloc[ri-1][col]
                        # කියලා pandas scalar lookup එකක් කළා — rows 6000ක් × cols 25ක් =
                        # ~150k lookups → export එකට තත්පර 20+. දැන් column values එක වරක්
                        # list එකකට convert කරලා index කරයි (~10x වේගවත්).
                        #
                        # 🐛 FIX: ඒ speed fix එකේදී .astype(str) කළ නිසා Qty columns
                        # සියල්ලම Excel එකට **text** විදිහට ගියා ("100.0" වගේ) —
                        # SUM/filter වැඩ කළේ නෑ, "number stored as text" warning එකත් ආවා,
                        # තවද පහළ TOTAL row එක විතරක් number විදිහට තිබුනා. දැන් numeric
                        # columns write_number() එකෙන්, අනිත් ඒවා string විදිහට යවයි.
                        NUM_COLS = set(['Actual Qty', 'Pick Quantity', 'Allocated', 'ATS'] + list(damage_remarks))
                        num_xl_cache = {}

                        def _num_fmt(base_fmt_key, props):
                            if base_fmt_key not in num_xl_cache:
                                p2 = dict(props); p2['num_format'] = '#,##0.###'
                                num_xl_cache[base_fmt_key] = wb.add_format(p2)
                            return num_xl_cache[base_fmt_key]

                        _fmt_props = {
                            'pick':  {'bg_color': '#E8F5E9', 'border': 1, 'font_size': 10},
                            'alloc': {'bg_color': '#E3F2FD', 'border': 1, 'font_size': 10, 'bold': True},
                            'dmg':   {'bg_color': '#FFE0E0', 'border': 1, 'font_size': 10},
                            'ats':   {'bg_color': '#FFF3CD', 'border': 1, 'font_size': 10, 'bold': True},
                            'norm':  {'border': 1, 'font_size': 10},
                        }
                        _colvals = {c: report_with_total[c].tolist() for c in report_cols}
                        for ci, col_name in enumerate(report_cols):
                            ws.write(0, ci, col_name, hdr_xl)
                            ws.set_column(ci, ci, 15)
                            _vals = _colvals[col_name]
                            if   col_name in ['Pick Quantity', 'Destination Country', 'Order NO']: cell_fmt, fkey = pick_xl,  'pick'
                            elif col_name == 'Allocated':        cell_fmt, fkey = alloc_xl, 'alloc'
                            elif col_name in damage_remarks:     cell_fmt, fkey = dmg_xl,   'dmg'
                            elif col_name == 'ATS':              cell_fmt, fkey = ats_xl,   'ats'
                            elif col_name == 'Remark':           cell_fmt, fkey = rmk_xl,   None
                            elif col_name in ['Vendor Name', 'COO']: cell_fmt, fkey = vnd_xl, None
                            else:                                cell_fmt, fkey = norm_xl,  'norm'
                            is_num_col = col_name in NUM_COLS and fkey is not None
                            for ri in range(1, len(report_df) + 1):
                                val = _vals[ri - 1]
                                if is_num_col:
                                    n = pd.to_numeric(val, errors='coerce')
                                    if pd.notna(n):
                                        ws.write_number(ri, ci, float(n), _num_fmt(fkey, _fmt_props[fkey]))
                                        continue
                                ws.write(ri, ci, sv(val), cell_fmt)
                        tot_idx = len(report_df) + 1
                        tot_num = wb.add_format({'bold': True, 'bg_color': '#1a1a1a', 'font_color': '#FFD700', 'border': 1, 'font_size': 10, 'num_format': '#,##0'})
                        tot_str = wb.add_format({'bold': True, 'bg_color': '#1a1a1a', 'font_color': '#FFD700', 'border': 1, 'font_size': 10})
                        _lastrow = report_with_total.iloc[-1]
                        for ci, col_name in enumerate(report_cols):
                            v = _lastrow[col_name]
                            try:    ws.write(tot_idx, ci, float(v) if v != '' else '', tot_num)
                            except: ws.write(tot_idx, ci, str(v), tot_str)
                        ws.freeze_panes(1, 0)

                        # ── Summary sheet ──
                        ws_s = wb.add_worksheet('Summary')
                        b_xl  = wb.add_format({'bold': True, 'font_size': 11})
                        v_xl  = wb.add_format({'font_size': 11, 'num_format': '#,##0'})
                        ok_xl = wb.add_format({'bold': True, 'font_color': '#27ae60', 'font_size': 11})
                        er_xl = wb.add_format({'bold': True, 'font_color': '#e74c3c', 'font_size': 11})
                        ws_s.set_column(0, 0, 34); ws_s.set_column(1, 1, 18)
                        summ = [
                            ('Inventory Total Actual Qty', int(inv_total_qty)),
                            ('Report Total Actual Qty', int(rpt_total_qty)),
                            ('Qty Match', 'YES' if qty_match else 'NO'), ('', ''),
                            (f'Pick Quantity ({LOC_PICK})', int(total_pick)),
                            (f'Allocated Qty ({LOC_ALLOC})', int(total_alloc)),
                            ('ATS Quantity', int(total_ats)),
                            ('Damage Quantity', int(total_dmg)),
                            ('Total Accounted', int(accounted)),
                            ('Unaccounted', int(inv_total_qty - accounted)), ('', ''),
                            ('Logic 1 — SC20 Picked (matched)', cnt['L1']),
                            ('Logic 1 — SC20 Unmatched', cnt['L1x']),
                            ('Logic 2 — master_pick_data match', cnt['L2']),
                            ('Logic 2b — System Pick (Körber pending)', cnt['L2b']),
                            ('Logic 3 — master_partial_data match', cnt['L3']),
                            ('Logic 3 — Unmatched', cnt['L3x']),
                            ('Logic 4 — Damage', cnt['L4']),
                            ('Logic 5 — ATS (Others)', cnt['L5']), ('', ''),
                            ('Blank Fill — via Pallet', fill_counts.get('A-Pallet', 0)),
                            ('Blank Fill — via Gen Pallet ID', fill_counts.get('B-GenPallet', 0)),
                            ('Blank Fill — via Pattern', fill_counts.get('C-Pattern', 0)),
                            ('Blank Fill — Total Cells', fill_total),
                            ('Still Blank Cells', still_blank), ('', ''),
                            ('Total Report Lines', len(report_df)),
                            ('Status = D Lines', d_count),
                            ('Status <> D Lines', len(report_df) - d_count),
                        ]
                        for ri, (lab, val) in enumerate(summ):
                            ws_s.write(ri, 0, lab, b_xl)
                            if isinstance(val, int): ws_s.write(ri, 1, val, v_xl)
                            elif val == 'YES': ws_s.write(ri, 1, val, ok_xl)
                            elif val == 'NO':  ws_s.write(ri, 1, val, er_xl)
                            else: ws_s.write(ri, 1, val)

                        # ── Unmatched sheet ──
                        ws_u = wb.add_worksheet('Unmatched')
                        u_hdr = wb.add_format({'bold': True, 'bg_color': '#e74c3c', 'font_color': '#fff', 'border': 1, 'font_size': 10})
                        u_ok  = wb.add_format({'bold': True, 'bg_color': '#27ae60', 'font_color': '#fff', 'font_size': 11})
                        u_row = wb.add_format({'border': 1, 'font_size': 10})
                        if not unmatched_df.empty:
                            for ci, colu in enumerate(unmatched_df.columns):
                                ws_u.write(0, ci, colu, u_hdr); ws_u.set_column(ci, ci, 22)
                            for ri2, row2 in unmatched_df.iterrows():
                                for ci2, val2 in enumerate(row2):
                                    ws_u.write(ri2 + 1, ci2, str(val2), u_row)
                        else:
                            ws_u.write(0, 0, '✅ No Unmatched Rows', u_ok)
                            ws_u.set_column(0, 0, 40)

                        # ── Blank_Fill sheet (Invoice / GRN / Supplier Hu audit) ──
                        ws_f = wb.add_worksheet('Blank_Fill')
                        f_hdr = wb.add_format({'bold': True, 'bg_color': '#2980b9', 'font_color': '#fff', 'border': 1, 'font_size': 10})
                        f_row = wb.add_format({'border': 1, 'font_size': 10})
                        f_ok  = wb.add_format({'bold': True, 'bg_color': '#27ae60', 'font_color': '#fff', 'font_size': 11})
                        if not fill_log_df.empty:
                            for ci, colf in enumerate(fill_log_df.columns):
                                ws_f.write(0, ci, colf, f_hdr); ws_f.set_column(ci, ci, 24)
                            for ri3, row3 in fill_log_df.iterrows():
                                for ci3, val3 in enumerate(row3):
                                    ws_f.write(ri3 + 1, ci3, str(val3), f_row)
                        else:
                            ws_f.write(0, 0, 'No blank cells were filled', f_ok)
                            ws_f.set_column(0, 0, 44)

                    st.download_button("⬇️ Download Inventory Details Report", data=out_fmt.getvalue(),
                        file_name=f"Inventory_Details_{datetime.now().strftime('%Y%m%d_%H%M%S')}.xlsx",
                        mime="application/vnd.ms-excel", use_container_width=True, type="primary")
                    show_confetti()



    # ==========================================================================
    # TAB 5: DAMAGE ITEMS
    # ==========================================================================
    # ==========================================================================
    # TAB: PACKING LIST & REF  (HKEFLPL + HKREF macros)
    # ==========================================================================
    elif choice == "🧾 Packing List & REF":
        st.title("🧾 Packing List & REF")
        st.caption("HKEFLPL සහ HKREF macros වල process එක. Macro run කරන්න, folders/files හදන්න, "
                   "Trash clean කරන්න ඕනේ නෑ — upload → Generate → download.")
        pl_tab, ref_tab = st.tabs(["📦 1. Packing List (PL)", "📑 2. REF Sheet"])

        # ───────────────────────── 1. PACKING LIST ─────────────────────────────
        with pl_tab:
            pl_src = st.radio(
                "Pallet data source", ["pick", "inv"], horizontal=True, key="pl_src",
                format_func=lambda k: {"pick": "📋 Physical Pick_Report (WMS_REQ file) — Recommended",
                                       "inv": "📦 Inventory Report + License Plate Allocation"}[k])
            u1, u2, u3 = st.columns(3)
            if pl_src == "pick":
                pl_inv_file = u1.file_uploader("WMS Pick Report (WMS_REQ-*.xlsx)", type=['xlsx', 'csv'],
                                               key="pl_pick_up",
                                               help="'Physical Pick_Report' sheet එක auto-select වේ")
            else:
                pl_inv_file = u1.file_uploader("Inventory Report (Körber export)", type=['xlsx', 'csv'],
                                               key="pl_inv_up")
            pl_req_file = u2.file_uploader("Customer Requirement (CustR / Req)", type=['xlsx', 'csv'],
                                           key="pl_req_up")
            pl_lp_file = u3.file_uploader("License Plate Contents (Allocation verify)", type=['xlsx', 'csv'],
                                          key="pl_lp_up",
                                          help="Allocation column = Load ID · Quantity එක 1000න් බෙදේ")

            if pl_inv_file and pl_req_file:
                if pl_src == "pick":
                    _pk, _pk_sheet = read_pick_report(pl_inv_file.getvalue(), pl_inv_file.name)
                    pl_inv = prepare_pick_report(_pk) if _pk is not None else None
                    if pl_inv is not None:
                        st.caption(f"📄 Sheet: **{_pk_sheet}** · rows **{len(pl_inv)}** · Ref No = Gen Pallet ID "
                                   "(partial නම්) / Pallet · QTY = Actual Qty")
                else:
                    pl_inv = cached_read_sheet(pl_inv_file.getvalue(), pl_inv_file.name, ('Pallet', 'Actual Qty'))
                pl_req_raw = cached_read_sheet(pl_req_file.getvalue(), pl_req_file.name, ('Product UPC',))
                pl_lp = None
                if pl_lp_file:
                    _lp_raw = cached_read_sheet(pl_lp_file.getvalue(), pl_lp_file.name,
                                                ('License Plate', 'Allocation'))
                    if _lp_raw is None:
                        st.error("❌ License Plate Contents file එකේ 'License Plate' / 'Allocation' columns නෑ.")
                        st.stop()
                    pl_lp = prepare_lp(_lp_raw)
                if pl_inv is None:
                    st.error("❌ Inventory file එකේ 'Pallet' / 'Actual Qty' header row එක හම්බුනේ නෑ.")
                    st.stop()
                if pl_req_raw is None:
                    st.error("❌ Customer Requirement file එකේ 'Product UPC' header row එක හම්බුනේ නෑ.")
                    st.stop()
                _rm, _fd, _ms = resolve_req_columns(pl_req_raw)
                pl_req = pl_req_raw.rename(columns=_rm)
                _ms = [m for m in _ms if m in ('Product UPC', 'PICK QTY', 'SO Number')]
                if _ms:
                    st.error("❌ Requirement file එකේ නැති columns: **"
                             + ", ".join(REQ_COLUMN_ALIASES[m][0] for m in _ms) + "**")
                    st.stop()
                for c in ('Country Name', 'Cust Name', 'SO Cust Order Number'):
                    if c not in pl_req.columns:
                        pl_req[c] = ''
                pl_req['SO Number'] = pl_req['SO Number'].map(sv).str.replace(r'\.0+$', '', regex=True)
                pl_req = pl_req[pl_req['Product UPC'].map(lambda v: not _blank(v))].reset_index(drop=True)

                # ── Load IDs (Module3 InputBox වෙනුවට) ──
                st.markdown("##### 1️⃣ Load ID(s) තෝරන්න")
                lid_opts = sorted(set(extract_load_ids(pl_inv)) | set(lp_load_ids(pl_lp)))
                lc1, lc2 = st.columns([2, 1])
                sel_lids = lc1.multiselect("Inventory / License Plate (Allocation) එකේ ඇති Load IDs",
                                           lid_opts, key="pl_lids",
                                           help="LP report එකේ Allocation (HKEFL-SO-...) සහ inventory එකේ "
                                                "Cust Po Number / Customer Po Number / Load Id columns වලින්")
                extra = lc2.text_input("හෝ type කරන්න (comma වලින් වෙන් කර)", key="pl_lids_txt",
                                       placeholder="SO-23359-11, SO-23359-12")
                load_ids = list(dict.fromkeys(sel_lids + [x.strip() for x in extra.split(',') if x.strip()]))

                # ── Requirement filter (Module2 SelectionSheet slicers වෙනුවට) ──
                st.markdown("##### 2️⃣ Customer Requirement filter (Slicer)")
                so_opts = sorted(pl_req['SO Number'].map(sv).unique())
                so_default = [s for s in so_opts if s and any(
                    re.search(r'(?<![A-Za-z0-9])' + re.escape(s) + r'(?![A-Za-z0-9])', l) for l in load_ids)]
                fc1, fc2, fc3 = st.columns([2, 2, 1])
                sel_so = fc1.multiselect("SO Number", so_opts, default=so_default,
                                         key=f"pl_so_{'|'.join(load_ids)}")
                ctry_opts = sorted(pl_req['Country Name'].map(sv).unique())
                sel_ctry = fc2.multiselect("Country Name", ctry_opts, default=ctry_opts, key="pl_ctry")
                sl_value = fc3.selectbox("SL OR NON SL", ["SL", "NON SL"], key="pl_sl")

                req_f = pl_req[pl_req['SO Number'].map(sv).isin(sel_so)
                               & pl_req['Country Name'].map(sv).isin(sel_ctry)].reset_index(drop=True)
                use_db_attr = st.checkbox(
                    "Inventory Report එකේ නැති allocated pallets වල details (UPC, Style...) system DB "
                    "pick data එකෙන් ගන්න", value=True, key="pl_use_db") \
                    if (pl_lp is not None and pl_src == "inv") else False

                inv_mask = _load_match_mask(pl_inv, load_ids)
                inv_f = pl_inv[inv_mask].reset_index(drop=True)
                lp_f = None
                if pl_lp is not None and load_ids and pl_src == "inv":
                    # ── LP Allocation = Load ID → allocate වූ pallets (Qty = Quantity/1000) ──
                    alloc_inv, lp_f = build_alloc_inventory(pl_inv, pl_lp, load_ids, use_db=use_db_attr)
                    if not alloc_inv.empty:
                        _pc = _col(pl_inv, 'Pallet')
                        _have = set(alloc_inv[_pc].map(_key))
                        inv_f = pd.concat([alloc_inv, inv_f[~inv_f[_pc].map(_key).isin(_have)]],
                                          ignore_index=True)

                m1, m2, m3, m4 = st.columns(4)
                m1.metric("Load IDs", len(load_ids))
                m2.metric("Pallets (filtered)", len(inv_f))
                m3.metric("Requirement lines (filtered)", len(req_f))
                m4.metric("Req Qty", f"{pd.to_numeric(req_f['PICK QTY'].map(sv).str.replace(',', ''), errors='coerce').sum():,.0f}")

                if lp_f is not None and '__src' in inv_f.columns:
                    _src_cnt = inv_f['__src'].fillna('Inventory Report (Load ID column)').value_counts()
                    st.caption("Pallet details source: " + " · ".join(f"{k}: **{v}**" for k, v in _src_cnt.items()))
                    if 'Not found' in _src_cnt.index:
                        st.warning(f"⚠️ Pallets **{int(_src_cnt['Not found'])}** ක details (UPC/Style) හම්බුනේ නෑ — "
                                   "Inventory Report එකේත් system DB එකේත් නෑ.")

                with st.expander("🔎 Filtered requirement preview", expanded=False):
                    st.dataframe(req_f.astype(str), use_container_width=True, hide_index=True)

                if st.button("⚙️ Generate Packing List(s)", type="primary", use_container_width=True,
                             disabled=not load_ids or req_f.empty):
                    if inv_f.empty:
                        st.error("❌ තෝරපු Load ID(s) වලට ගැලපෙන inventory rows නෑ.")
                    else:
                        # ══ Load ID එකකට වෙනම PL / Comparison / Verify ══
                        ts = datetime.now().strftime('%Y%m%d_%H%M')
                        results, no_rows = [], []
                        c_ctry_inv = _col(inv_f, 'Country Name')
                        for lid in load_ids:
                            _m = _load_match_mask(inv_f, [lid])
                            if '__Load ID' in inv_f.columns:
                                _m |= inv_f['__Load ID'].map(sv).str.upper() == lid.upper()
                            inv_l = inv_f[_m].reset_index(drop=True)
                            if inv_l.empty:
                                no_rows.append(lid)
                                continue
                            # requirement → මේ Load ID එකේ SO Number (+ Country) පමණක්
                            req_l = req_f[req_f['SO Number'].map(lambda so: bool(so) and bool(re.search(
                                r'(?<![A-Za-z0-9])' + re.escape(so) + r'(?![A-Za-z0-9])', lid, re.IGNORECASE)))]
                            if c_ctry_inv and not req_l.empty:
                                _ctr = set(inv_l[c_ctry_inv].map(sv).str.upper()) - {''}
                                _rc = req_l[req_l['Country Name'].map(sv).str.upper().isin(_ctr)]
                                req_l = _rc if not _rc.empty else req_l
                            req_fallback = req_l.empty          # වෙන SO එකක data ගන්නේ නෑ
                            req_l = req_l.reset_index(drop=True)

                            cmp_df = build_comparison(req_l, inv_l)
                            _inv_pl = inv_l.drop(columns=[c for c in ('__src', '__Load ID') if c in inv_l.columns])
                            pl_df, n_filled = build_packing_list(pl_inv, _inv_pl, req_l, sl_value)
                            ver_df = None
                            if pl_lp is not None:
                                if pl_src == "pick":
                                    ver_df = build_pick_verify(inv_l, pl_lp, [lid])
                                elif lp_f is not None:
                                    _pat = _id_pats([lid])
                                    _lpl = lp_f[lp_f['Allocation'].map(lambda a: any(p.search(a) for p in _pat))]
                                    ver_df = build_alloc_verify(pl_inv, _lpl.reset_index(drop=True), [lid],
                                                                use_db=use_db_attr)
                            tag = re.sub(r'[^A-Za-z0-9_-]+', '_', lid)[:60]
                            results.append({
                                'lid': lid, 'req_fallback': req_fallback,
                                'cmp': cmp_df, 'pl': pl_df, 'filled': n_filled,
                                'pl_bytes': pl_to_excel(pl_df), 'cmp_bytes': comparison_to_excel(cmp_df),
                                'pl_name': f"PL_{tag}_{ts}.xlsx", 'cmp_name': f"Final_Summary_{tag}_{ts}.xlsx",
                                'ver': ver_df,
                                'ver_bytes': alloc_verify_to_excel(ver_df, cmp_df) if ver_df is not None else None,
                                'ver_name': f"Allocation_Verify_{tag}_{ts}.xlsx",
                            })
                        zip_bytes = None
                        if results:
                            import zipfile
                            zb = io.BytesIO()
                            with zipfile.ZipFile(zb, 'w', zipfile.ZIP_DEFLATED) as zf:
                                for r_ in results:
                                    folder = re.sub(r'[^A-Za-z0-9_-]+', '_', r_['lid'])
                                    zf.writestr(f"{folder}/{r_['pl_name']}", r_['pl_bytes'])
                                    zf.writestr(f"{folder}/{r_['cmp_name']}", r_['cmp_bytes'])
                                    if r_['ver_bytes']:
                                        zf.writestr(f"{folder}/{r_['ver_name']}", r_['ver_bytes'])
                            zip_bytes = zb.getvalue()
                        st.session_state['pl_result'] = {'items': results, 'no_rows': no_rows,
                                                         'zip': zip_bytes, 'zip_name': f"Packing_Lists_{ts}.zip"}

            res_all = st.session_state.get('pl_result')
            if res_all and 'items' in res_all:
                st.divider()
                if res_all['no_rows']:
                    st.warning("⚠️ Data නැති Load IDs (skip කළා): " + ", ".join(res_all['no_rows']))
                items = res_all['items']
                if items:
                    # ── සියලු Load IDs overview ──
                    ov = []
                    for r_ in items:
                        _v = r_['ver']
                        ov.append({
                            'Load ID': r_['lid'], 'Cartons': len(r_['pl']),
                            'QTY': _int_if_whole(pd.to_numeric(r_['pl']['QTY'], errors='coerce').sum()),
                            'UPCs': len(r_['cmp']),
                            'Mismatches': int((r_['cmp']['Status'] == 'MISMATCH').sum()) if not r_['cmp'].empty else 0,
                            'Allocation Issues': '' if _v is None else int((~_v['Status'].isin(['MATCHED', 'ALLOCATED'])).sum()),
                            'Requirement': '❌ SO not in Req' if r_['req_fallback'] else '✅ Matched',
                        })
                    st.markdown(f"**📦 Load IDs {len(items)} කට Packing Lists වෙන වෙනම හැදුණා**")
                    st.dataframe(pd.DataFrame(ov).astype(str), use_container_width=True, hide_index=True)
                    if res_all.get('zip'):
                        st.download_button(f"⬇️ Download All ({len(items)} Load IDs · ZIP)", data=res_all['zip'],
                                           file_name=res_all['zip_name'], mime="application/zip",
                                           use_container_width=True, type="primary", key="pl_zip_dl")

                    def _hl_mis(row):
                        return (['background-color: #FF0000; color: #FFFFFF'] if row['Status'] == 'MISMATCH'
                                else ['']) * len(row)

                    def _hl_ver(row):
                        return (['background-color: #FFC7CE'] if row['Status'] not in ('MATCHED', 'ALLOCATED')
                                else ['']) * len(row)

                    for ti, (tab_, res) in enumerate(zip(st.tabs([r_['lid'] for r_ in items]), items)):
                        with tab_:
                            if res['req_fallback']:
                                st.warning(f"⚠️ **{res['lid']}** එකේ SO Number එක Customer Requirement එකේ නෑ — "
                                           "Order Ref. pick report එකෙන් ගත්තා; Customer / SO Cust Order Number හිස්. "
                                           "Comparison එකේ Cus Qty = 0.")
                            cmp_df = res['cmp']
                            n_mis = int((cmp_df['Status'] == 'MISMATCH').sum()) if not cmp_df.empty else 0
                            r1, r2, r3, r4 = st.columns(4)
                            r1.metric("PL lines (cartons)", len(res['pl']))
                            r2.metric("UPCs compared", len(cmp_df))
                            r3.metric("Mismatches", n_mis)
                            r4.metric("Composition auto-filled", res['filled'])
                            if n_mis:
                                st.error(f"⚠️ Customer Qty සහ Pick/Inventory Qty ගැලපෙන්නේ නැති UPC **{n_mis}** ක් තියෙනවා.")
                            else:
                                st.success("✅ සියලු UPCs MATCHED.")
                            st.markdown("**Comparison Summary**")
                            try:
                                st.dataframe(cmp_df.astype(str).style.apply(_hl_mis, axis=1),
                                             use_container_width=True, hide_index=True)
                            except Exception:
                                st.dataframe(cmp_df.astype(str), use_container_width=True, hide_index=True)
                            ver = res.get('ver')
                            if ver is not None:
                                _qcol = 'Pick Report Qty' if 'Pick Report Qty' in ver.columns else 'System Pick Qty'
                                st.markdown(f"**🔐 Allocation Verify — License Plate (Quantity ÷ 1000) vs "
                                            f"{_qcol.replace(' Qty', '')}**")
                                _bad = ver[~ver['Status'].isin(['MATCHED', 'ALLOCATED'])]
                                a1, a2, a3, a4 = st.columns(4)
                                a1.metric("Allocated pallets (LP)", int((ver['Allocated Qty (LP/1000)'] != '').sum()))
                                a2.metric("Allocated Qty", f"{pd.to_numeric(ver['Allocated Qty (LP/1000)'], errors='coerce').sum():,.0f}")
                                a3.metric(_qcol, f"{pd.to_numeric(ver[_qcol], errors='coerce').sum():,.0f}")
                                a4.metric("Issues", len(_bad))
                                if len(_bad):
                                    st.error("⚠️ Allocation එකේ ගැටලු: " + ", ".join(
                                        f"{k} **{v}**" for k, v in _bad['Status'].value_counts().items()))
                                else:
                                    st.success("✅ Körber allocation එක pick report එක්ක ගැලපෙනවා.")
                                try:
                                    st.dataframe(ver.astype(str).style.apply(_hl_ver, axis=1),
                                                 use_container_width=True, hide_index=True)
                                except Exception:
                                    st.dataframe(ver.astype(str), use_container_width=True, hide_index=True)
                            st.markdown("**Packing List**")
                            st.dataframe(res['pl'].rename(columns={'UOM.1': 'UOM '}).astype(str),
                                         use_container_width=True, hide_index=True)
                            d1, d2, d3 = st.columns(3)
                            d1.download_button("⬇️ Packing List (PL.xlsx format)", data=res['pl_bytes'],
                                               file_name=res['pl_name'], mime="application/vnd.ms-excel",
                                               use_container_width=True, type="primary", key=f"pl_dl_{ti}")
                            d2.download_button("⬇️ Comparison Summary", data=res['cmp_bytes'],
                                               file_name=res['cmp_name'], mime="application/vnd.ms-excel",
                                               use_container_width=True, key=f"cmp_dl_{ti}")
                            if res.get('ver_bytes'):
                                d3.download_button("⬇️ Allocation Verify", data=res['ver_bytes'],
                                                   file_name=res['ver_name'], mime="application/vnd.ms-excel",
                                                   use_container_width=True, key=f"ver_dl_{ti}")
                    st.info("👉 PL එකේ **Item**, cartons (NO OF CTNs / merge), **Dimensions** සහ **Volume** "
                            "fill කරලා, ඊළඟට **📑 2. REF Sheet** tab එකට upload කරන්න.")

        # ───────────────────────────── 2. REF ──────────────────────────────────
        with ref_tab:
            v1, v2 = st.columns(2)
            ref_pl_file = v1.file_uploader("PL-Sheet (fill කළ Packing List)", type=['xlsx'], key="ref_pl_up")
            ref_ob_file = v2.file_uploader("Outbound Staged Licence Plate (optional)", type=['xlsx', 'csv'],
                                           key="ref_ob_up")
            use_db = st.checkbox("Outbound file එකේ නැති Ref No සඳහා system DB (pick / partial data) එකෙන් "
                                 "Client SO Line + Customer Reference No. fill කරන්න", value=True, key="ref_use_db")

            if ref_pl_file and st.button("⚙️ Generate REF", type="primary", use_container_width=True):
                pl_info = read_pl_sheet(ref_pl_file)
                if pl_info is None:
                    st.error("❌ PL-Sheet එකේ 'Ref No.' header row එක හම්බුනේ නෑ.")
                elif pl_info['last'] < pl_info['first']:
                    st.error("❌ PL-Sheet එකේ data rows නෑ.")
                else:
                    ob_lk, ob_n = ({}, 0)
                    if ref_ob_file:
                        ob_lk, ob_n = read_outbound_lookup(ref_ob_file)
                        if ob_lk is None:
                            st.error("❌ Outbound file එකේ 'Hu Id' column එක හම්බුනේ නෑ.")
                            st.stop()
                    db_lk = db_ref_lookup() if use_db else None
                    grid, merges, stats = build_ref(pl_info, ob_lk, db_lk)
                    st.session_state['ref_result'] = {
                        'grid': grid, 'stats': stats, 'bytes': ref_to_excel(grid, merges),
                        'src_rows': pl_info['last'] - pl_info['first'] + 1,
                        'name': f"REF-{datetime.now().strftime('%m-%d')}.xlsx",
                    }

            rres = st.session_state.get('ref_result')
            if rres:
                st.divider()
                stt = rres['stats']
                x1, x2, x3, x4 = st.columns(4)
                x1.metric("Rows copied", len(rres['grid']))
                x2.metric("From Outbound", stt['outbound'])
                x3.metric("From System DB", stt['db'])
                x4.metric("Not found", len(stt['missing']))
                # Module2 validation — copied rows == source rows
                if len(rres['grid']) == rres['src_rows']:
                    st.success(f"✅ Row counts verified — {rres['src_rows']} rows (PL-Sheet → REF).")
                else:
                    st.error(f"⚠️ Row count mismatch: REF {len(rres['grid'])} / PL-Sheet {rres['src_rows']}.")
                if stt['missing']:
                    st.warning("Client SO Line / Customer Reference No. හම්බුනේ නැති Ref No: "
                               + ", ".join(stt['missing'][:30]) + (" ..." if len(stt['missing']) > 30 else ""))
                prev = pd.DataFrame(
                    [[('(Volume)' if v == '__VOL__' else v) for v in r] for r in rres['grid']],
                    columns=['NO OF CTNs', 'Ref No.', 'Item', 'SL OR NON SL', 'Composition', 'Prod Code',
                             'Client SO Line', 'Customer Reference No.', 'QTY', 'Net WT in Kgs',
                             'GROSS WT in Kgs', 'L', 'W', 'H', 'Volume'])
                st.dataframe(prev.astype(str).replace('None', ''), use_container_width=True, hide_index=True)
                st.download_button("⬇️ Download REF", data=rres['bytes'], file_name=rres['name'],
                                   mime="application/vnd.ms-excel", use_container_width=True, type="primary")

    elif choice == "🩹 Damage Items":
        st.title("🩹 Damage Items Management")
        st.info("Damage items Pallet/Actual Qty/Remark සහිතව upload කරන්න. මෙම Pallets pick operations වලින් automatically exclude වේ.")

        dmg_tab1, dmg_tab2 = st.tabs(["📤 Upload Damage Items", "📋 View Damage Records"])

        with dmg_tab1:
            st.subheader("Upload Damage Items File")
            st.caption("File එකේ Pallet, Actual Qty, Remark columns තිබිය යුතුය.")
            dmg_file = st.file_uploader("Upload Damage Items (CSV/Excel)", type=['csv', 'xlsx'], key="dmg_uploader")
            if dmg_file:
                dmg_preview = pd.read_csv(dmg_file) if dmg_file.name.endswith('.csv') else pd.read_excel(dmg_file)
                st.dataframe(dmg_preview.astype(str), use_container_width=True)
                if st.button("💾 Save Damage Items", type="primary"):
                    with st.spinner("Saving Damage Items..."):
                        pallet_col = next((c for c in dmg_preview.columns if 'pallet' in c.lower()), None)
                        qty_col    = next((c for c in dmg_preview.columns if 'actual qty' in c.lower() or 'qty' in c.lower()), None)
                        remark_col = next((c for c in dmg_preview.columns if 'remark' in c.lower()), None)
                        if not pallet_col or not qty_col:
                            st.error("File must have 'Pallet' and 'Actual Qty' columns.")
                        else:
                            rows_to_add = []
                            for _, row in dmg_preview.iterrows():
                                rows_to_add.append({
                                    # 🐛 FIX: හිස් cell එකක් str() කරද්දී 'nan' කියන
                                    # string එක DB එකට ගියා. sv() එකෙන් blank වේ.
                                    'Pallet':     sv(row.get(pallet_col, '')),
                                    'Actual Qty': sv(row.get(qty_col, '')),
                                    'Remark':     (sv(row.get(remark_col, '')) or 'Damage') if remark_col else 'Damage',
                                    'Date Added': datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                                    'Added By':   current_user,
                                })
                            DBManager.insert_rows("damage_items", rows_to_add)
                            st.success(f"✅ {len(rows_to_add)} Damage Items saved! These pallets will be excluded from picks.")
                            show_confetti()

        with dmg_tab2:
            st.subheader("Damage Items Records")
            dmg_df = DBManager.read_table("damage_items")
            if dmg_df.empty:
                st.info("Damage Items records නොමැත.")
            else:
                st.metric("Total Damage Records", len(dmg_df))
                st.dataframe(dmg_df.astype(str), use_container_width=True)
                out_dmg = io.BytesIO()
                with pd.ExcelWriter(out_dmg, engine='xlsxwriter') as writer:
                    dmg_df.to_excel(writer, sheet_name='Damage_Items', index=False)
                st.download_button("⬇️ Download Damage Records", data=out_dmg.getvalue(),
                    file_name=f"Damage_Items_{datetime.now().strftime('%Y%m%d')}.xlsx", mime="application/vnd.ms-excel")
                st.divider()
                st.subheader("🗑️ Remove Damage Record")
                if 'Pallet' in dmg_df.columns:
                    remove_pallet = st.selectbox("Select Pallet to Remove:", dmg_df['Pallet'].dropna().unique())
                    if st.button("Remove Damage Record"):
                        DBManager.delete_where_eq("damage_items", "Pallet", remove_pallet)
                        st.success(f"✅ Pallet **{remove_pallet}** removed from Damage list.")
                        st.rerun()

    # ==========================================================================
    # TAB 6: VENDOR MAINTAIN
    # ==========================================================================
    elif choice == "🏷️ Vendor Maintain":
        st.title("🏷️ Vendor Maintain")
        st.info("Vendor Name සහ ඒ vendor ට අදාළ Country මෙහි register කරන්න. Reports වල Vendor Country column automatically populate වේ.")

        vnd_tab1, vnd_tab2 = st.tabs(["➕ Add / Update Vendor", "📋 View All Vendors"])

        with vnd_tab1:
            st.subheader("Add New Vendor")
            with st.form("add_vendor_form"):
                new_vnd_name    = st.text_input("Vendor Name")
                new_vnd_country = st.text_input("Country")
                vnd_submitted   = st.form_submit_button("💾 Save Vendor", type="primary")
                if vnd_submitted:
                    if not new_vnd_name.strip():
                        st.error("Vendor Name is required.")
                    elif not new_vnd_country.strip():
                        st.error("Country is required.")
                    else:
                        existing_vnd = DBManager.read_table("vendor_maintain")
                        if not existing_vnd.empty and 'Vendor Name' in existing_vnd.columns:
                            dup = existing_vnd[existing_vnd['Vendor Name'].astype(str).str.strip().str.lower() == new_vnd_name.strip().lower()]
                            if not dup.empty:
                                # Update existing
                                DBManager._overwrite_table(
                                    "vendor_maintain",
                                    existing_vnd.assign(**{
                                        'Country': existing_vnd.apply(
                                            lambda r: new_vnd_country.strip() if str(r['Vendor Name']).strip().lower() == new_vnd_name.strip().lower() else r['Country'],
                                            axis=1
                                        )
                                    })
                                )
                                st.success(f"✅ Vendor **{new_vnd_name}** updated → Country: **{new_vnd_country}**")
                            else:
                                DBManager.insert_rows("vendor_maintain", [{'Vendor Name': new_vnd_name.strip(), 'Country': new_vnd_country.strip()}])
                                st.success(f"✅ Vendor **{new_vnd_name}** added!")
                        else:
                            DBManager.insert_rows("vendor_maintain", [{'Vendor Name': new_vnd_name.strip(), 'Country': new_vnd_country.strip()}])
                            st.success(f"✅ Vendor **{new_vnd_name}** added!")
                        DBManager.invalidate("vendor_maintain")
                        show_confetti()

            st.divider()
            st.subheader("📤 Bulk Upload Vendors (CSV/Excel)")
            st.caption("File columns: **Vendor Name**, **Country**")
            vnd_file = st.file_uploader("Upload Vendor List", type=['csv', 'xlsx'], key="vnd_bulk_uploader")
            if vnd_file:
                vnd_upload_df = pd.read_csv(vnd_file) if vnd_file.name.endswith('.csv') else pd.read_excel(vnd_file)
                vnd_upload_df.columns = [str(c).strip() for c in vnd_upload_df.columns]
                st.dataframe(vnd_upload_df.astype(str), use_container_width=True)
                vnd_col_l = {c.lower(): c for c in vnd_upload_df.columns}
                vn_col = vnd_col_l.get('vendor name')
                cn_col_v = vnd_col_l.get('country')
                if not vn_col or not cn_col_v:
                    st.error("❌ File must have 'Vendor Name' and 'Country' columns.")
                else:
                    if st.button("💾 Bulk Save Vendors", type="primary"):
                        rows_v = [
                            {'Vendor Name': str(r[vn_col]).strip(), 'Country': str(r[cn_col_v]).strip()}
                            for _, r in vnd_upload_df.iterrows()
                            if str(r.get(vn_col, '')).strip()
                        ]
                        # Overwrite with merge logic: keep existing + add new, update existing
                        existing_vnd2 = DBManager.read_table("vendor_maintain")
                        if not existing_vnd2.empty and 'Vendor Name' in existing_vnd2.columns:
                            existing_map = {str(v).strip().lower(): i for i, v in enumerate(existing_vnd2['Vendor Name'])}
                            for rv in rows_v:
                                k = rv['Vendor Name'].lower()
                                if k in existing_map:
                                    existing_vnd2.at[existing_map[k], 'Country'] = rv['Country']
                                else:
                                    existing_vnd2 = pd.concat([existing_vnd2, pd.DataFrame([rv])], ignore_index=True)
                            DBManager._overwrite_table("vendor_maintain", existing_vnd2)
                        else:
                            DBManager.insert_rows("vendor_maintain", rows_v)
                        DBManager.invalidate("vendor_maintain")
                        st.success(f"✅ {len(rows_v)} vendors saved!")
                        show_confetti()

        with vnd_tab2:
            st.subheader("Vendor List")
            vnd_df = DBManager.read_table("vendor_maintain")
            if vnd_df.empty:
                st.info("Vendor records නොමැත. 'Add / Update Vendor' tab හි vendors add කරන්න.")
            else:
                st.metric("Total Vendors", len(vnd_df))
                st.dataframe(vnd_df.astype(str), use_container_width=True)
                out_vnd = io.BytesIO()
                with pd.ExcelWriter(out_vnd, engine='xlsxwriter') as writer:
                    vnd_df.to_excel(writer, sheet_name='Vendor_Maintain', index=False)
                st.download_button("⬇️ Download Vendor List", data=out_vnd.getvalue(),
                    file_name=f"Vendor_List_{datetime.now().strftime('%Y%m%d')}.xlsx", mime="application/vnd.ms-excel")

                st.divider()
                st.subheader("🗑️ Remove Vendor")
                if 'Vendor Name' in vnd_df.columns:
                    rem_vendor = st.selectbox("Select Vendor to Remove:", vnd_df['Vendor Name'].dropna().unique())
                    if st.button("Remove Vendor", type="primary"):
                        DBManager.delete_where_eq("vendor_maintain", "Vendor Name", rem_vendor)
                        DBManager.invalidate("vendor_maintain")
                        st.success(f"✅ Vendor **{rem_vendor}** removed.")
                        st.rerun()

    # ==========================================================================
    # TAB 7: ADMIN SETTINGS
    # ==========================================================================
    elif choice == "🔄 Revert/Delete Picks":
        st.title("🔄 Revert / Delete Picked Data")
        del_tab1, del_tab2, del_tab3, del_tab4 = st.tabs([
            "📁 Upload File to Delete", "🆔 Delete by Load ID Only",
            "🗂️ Delete by Batch ID",   "📦 Delete by Pallet"
        ])

        # ── Helper: archive deleted rows to old_history ────────────────────────
        def _archive_to_old_history(deleted_pick_df, deleted_partial_df, reason="Deleted"):
            """deleted rows → old_history table に insert"""
            OLD_HISTORY_COL_MAP = {
                'Wh Id': 'wh_id', 'Client Code': 'client_code', 'Pallet': 'pallet',
                'Invoice Number': 'invoice_number', 'Location Id': 'location_id',
                'Item Number': 'item_number', 'Description': 'description',
                'Lot Number': 'lot_number', 'Actual Qty': 'actual_qty',
                'Unavailable Qty': 'unavailable_qty', 'Uom': 'uom', 'Status': 'status',
                'Mlp': 'mlp', 'Stored Attribute Id': 'stored_attribute_id',
                'Fifo Date': 'fifo_date', 'Expiration Date': 'expiration_date',
                'Grn Number': 'grn_number', 'Gate Pass Id': 'gate_pass_id',
                'Cust Dec No': 'cust_dec_no', 'Color': 'color', 'Size': 'size',
                'Style': 'style', 'Supplier': 'supplier', 'Plant': 'plant',
                'Client So': 'client_so', 'Client So Line': 'client_so_line',
                'Po Cust Dec': 'po_cust_dec', 'Customer Ref Number': 'customer_ref_number',
                'Item Id': 'item_id', 'Invoice Number 1': 'invoice_number1',
                'Transaction': 'transaction', 'Order Type': 'order_type',
                'Order Number': 'order_number', 'Store Order Number': 'store_order_number',
                'Customer Po Number': 'customer_po_number', 'Partial Order Flag': 'partial_order_flag',
                'Order Date': 'order_date', 'Load Id': 'load_id', 'Asn Number': 'asn_number',
                'Po Number': 'po_number', 'Supplier Hu': 'supplier_hu',
                'New Item Number': 'new_item_number', 'Asn Line Number': 'asn_line_number',
                'Received Gross Weight': 'received_gross_weight',
                'Current Gross Weight': 'current_gross_weight',
                'Received Net Weight': 'received_net_weight',
                'Current Net Weight': 'current_net_weight', 'Supplier Desc': 'supplier_desc',
                'Cbm': 'cbm', 'Container Type': 'container_type',
                'Display Item Number': 'display_item_number', 'Old Item Number': 'old_item_number',
                'Inventory Type': 'inventory_type', 'Type Qc': 'type_qc',
                'Vendor Name': 'vendor_name', 'Manufacture Date': 'manufacture_date',
                'Suom': 'suom', 'S Qty': 's_qty', 'Pick Id': 'pick_id',
                'Downloaded Date': 'downloaded_date', 'Batch ID': 'batch_id',
                'SO Number': 'so_number', 'Generated Load ID': 'generated_load_id',
                'Country Name': 'country_name', 'Pick Quantity': 'pick_quantity',
                'Remark': 'remark',
                # partial-specific
                'Partial Qty': 'partial_qty', 'Gen Pallet ID': 'gen_pallet_id',
                'Balance Qty': 'balance_qty',
            }
            try:
                sb = get_supabase_client()
                rows_to_archive = []
                deleted_at_str  = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

                def _df_to_archive_rows(df, source_table):
                    rows = []
                    for _, r in df.iterrows():
                        db_row = {'source_table': source_table, 'deleted_at': deleted_at_str,
                                  'deleted_by': current_user, 'delete_reason': reason}
                        for app_col, db_col in OLD_HISTORY_COL_MAP.items():
                            # 🐛 FIX: pandas nullable dtypes එකෙන් එන '<NA>' / 'NaT'
                            # tokens කලින් check එකේ තිබුනේ නෑ — ඒවා archive එකට
                            # real value විදිහට ගියා. sv() එකෙන් ඔක්කොම cover වේ.
                            val = r.get(app_col, None)
                            db_row[db_col] = None if sv(val) == '' else val
                        rows.append(db_row)
                    return rows

                if deleted_pick_df is not None and not deleted_pick_df.empty:
                    rows_to_archive.extend(_df_to_archive_rows(deleted_pick_df, 'master_pick_data'))
                if deleted_partial_df is not None and not deleted_partial_df.empty:
                    rows_to_archive.extend(_df_to_archive_rows(deleted_partial_df, 'master_partial_data'))

                if rows_to_archive:
                    chunk_size = 500
                    for i in range(0, len(rows_to_archive), chunk_size):
                        sb.table('old_history').insert(rows_to_archive[i:i+chunk_size]).execute()
                    DBManager.invalidate('old_history')
                return len(rows_to_archive)
            except Exception as _arch_err:
                st.warning(f"⚠️ Archive to old_history failed: {_arch_err}")
                return 0

        def _cancel_load_history_picks(deleted_pick_df, deleted_partial_df):
            """Per Logic.txt Revert/Delete: after archiving to old_history, find matching
            load_history rows by Generated Load ID and set pick_status = 'Cancelled'."""
            try:
                # Collect all Generated Load IDs from deleted rows
                cancelled_load_ids = set()
                if deleted_pick_df is not None and not deleted_pick_df.empty:
                    for col in ['Generated Load ID', 'Load Id', 'load_id']:
                        if col in deleted_pick_df.columns:
                            cancelled_load_ids.update(
                                deleted_pick_df[col].dropna().astype(str).str.strip().tolist()
                            )
                            break
                if deleted_partial_df is not None and not deleted_partial_df.empty:
                    for col in ['Load ID', 'load_id']:
                        if col in deleted_partial_df.columns:
                            cancelled_load_ids.update(
                                deleted_partial_df[col].dropna().astype(str).str.strip().tolist()
                            )
                            break
                cancelled_load_ids.discard('')
                cancelled_load_ids.discard('nan')
                cancelled_load_ids.discard('None')

                if not cancelled_load_ids:
                    return 0

                sb_c = get_supabase_client()
                _cancelled_count = 0
                for _lid_c in cancelled_load_ids:
                    try:
                        _res_c = sb_c.table('load_history')\
                            .update({'pick_status': 'Cancelled'})\
                            .eq('generated_load_id', _lid_c)\
                            .execute()
                        _cancelled_count += len(_res_c.data) if _res_c.data else 0
                    except Exception:
                        pass
                if _cancelled_count > 0:
                    DBManager.invalidate('load_history')
                    st.info(f"🚫 load_history: **{_cancelled_count}** entries marked as **Cancelled** (Load IDs: {', '.join(list(cancelled_load_ids)[:3])}{'...' if len(cancelled_load_ids) > 3 else ''})")
                return _cancelled_count
            except Exception as _cl_err:
                st.warning(f"⚠️ Cancel load_history status failed: {_cl_err}")
                return 0

        with del_tab1:
            st.info("Load ID, Pallet සහ Actual Qty අඩංගු Excel/CSV file upload කිරීමෙන් Master_Pick_Data **සහ Master_Partial_Data** හි matching records delete කර **old_history** table update වේ.")
            del_file = st.file_uploader("Upload Data to Delete", type=['csv', 'xlsx'], key="del_file_uploader")
            if del_file:
                if st.button("🗑️ Delete Matching Records", type="primary"):
                    with st.spinner("Deleting..."):
                        del_df = pd.read_csv(del_file) if del_file.name.endswith('.csv') else pd.read_excel(del_file)
                        del_df.columns = del_df.columns.str.strip().str.upper()
                        if not all(col in del_df.columns for col in ['LOAD ID', 'PALLET', 'ACTUAL QTY']):
                            st.error("File must contain 'Load ID', 'Pallet', and 'Actual Qty' columns.")
                            st.stop()

                        master_pick_df = DBManager.read_table("master_pick_data")
                        deleted_pick_rows = pd.DataFrame()
                        if not master_pick_df.empty:
                            initial_len = len(master_pick_df)
                            temp_master = master_pick_df.copy()
                            temp_master.columns = temp_master.columns.str.strip().str.upper()
                            gen_lid_col = 'GENERATED LOAD ID' if 'GENERATED LOAD ID' in temp_master.columns else 'LOAD ID'
                            temp_master['MATCH_KEY'] = (
                                temp_master[gen_lid_col].astype(str).str.strip() + "_" +
                                temp_master['PALLET'].astype(str).str.strip() + "_" +
                                pd.to_numeric(temp_master['ACTUAL QTY'], errors='coerce').fillna(0).astype(str)
                            )
                            del_df['MATCH_KEY'] = (
                                del_df['LOAD ID'].astype(str).str.strip() + "_" +
                                del_df['PALLET'].astype(str).str.strip() + "_" +
                                pd.to_numeric(del_df['ACTUAL QTY'], errors='coerce').fillna(0).astype(str)
                            )
                            keys_to_delete    = del_df['MATCH_KEY'].tolist()
                            mask_del          = temp_master['MATCH_KEY'].isin(keys_to_delete)
                            deleted_pick_rows = master_pick_df[mask_del]
                            filtered_master   = master_pick_df[~mask_del]
                            deleted_count     = initial_len - len(filtered_master)
                            if deleted_count > 0:
                                # 🐛 FIX: write එක fail වුනොත් delete වුනේ නෑ — success
                                # message එකක් පෙන්නන්නත්, ඒ rows archive කරන්නත් බෑ.
                                if DBManager._overwrite_table("master_pick_data", filtered_master):
                                    st.success(f"✅ {deleted_count} records deleted from Master_Pick_Data!")
                                else:
                                    deleted_pick_rows = pd.DataFrame()
                                    st.error("❌ Master_Pick_Data delete fail වුනා — කිසිවක් වෙනස් වුනේ නෑ.")
                            else:
                                st.warning("⚠️ Matching records not found in Master_Pick_Data.")

                        # ── Also delete matching pallets from master_partial_data ──
                        del_pallets = set(del_df['PALLET'].astype(str).str.strip().tolist())
                        del_load_ids_file = set(del_df['LOAD ID'].astype(str).str.strip().tolist())
                        mpart_df = DBManager.read_table("master_partial_data")
                        deleted_partial_rows = pd.DataFrame()
                        if not mpart_df.empty and 'Pallet' in mpart_df.columns:
                            mpart_mask = mpart_df['Pallet'].astype(str).str.strip().isin(del_pallets)
                            if 'Load ID' in mpart_df.columns:
                                mpart_mask &= mpart_df['Load ID'].astype(str).str.strip().isin(del_load_ids_file)
                            deleted_partial_rows = mpart_df[mpart_mask]
                            if not deleted_partial_rows.empty:
                                filtered_mpart = mpart_df[~mpart_mask]
                                if DBManager._overwrite_table("master_partial_data", filtered_mpart):
                                    st.success(f"✅ {len(deleted_partial_rows)} records deleted from Master_Partial_Data!")
                                else:
                                    deleted_partial_rows = pd.DataFrame()
                                    st.error("❌ Master_Partial_Data delete fail වුනා — කිසිවක් වෙනස් වුනේ නෑ.")

                        archived = _archive_to_old_history(deleted_pick_rows, deleted_partial_rows, reason="File Upload Delete")
                        if archived > 0:
                            st.info(f"📁 {archived} rows archived to old_history.")
                        _cancel_load_history_picks(deleted_pick_rows, deleted_partial_rows)
                        show_confetti()

        with del_tab2:
            st.info("Load ID(s) delete කිරීමෙන් Master_Pick_Data **සහ Master_Partial_Data** records remove කර **old_history** update වේ. Load_History නොවෙනස්ව.")
            lid_method = st.radio("Delete Method:", ["⌨️ Type Load ID", "📂 Upload Load ID List (Excel/CSV)"], horizontal=True, key="lid_del_method")
            if lid_method == "⌨️ Type Load ID":
                del_load_id = st.text_input("🆔 Enter Load ID to Delete:")
                load_ids_to_delete = [del_load_id.strip()] if del_load_id.strip() else []
            else:
                lid_file = st.file_uploader("📂 Upload Load ID List", type=['csv', 'xlsx'], key="lid_file_uploader")
                load_ids_to_delete = []
                if lid_file:
                    lid_df  = pd.read_csv(lid_file) if lid_file.name.endswith('.csv') else pd.read_excel(lid_file)
                    lid_col = next((c for c in lid_df.columns if str(c).strip().lower() == 'load id'), None)
                    if lid_col:
                        load_ids_to_delete = [str(v).strip() for v in lid_df[lid_col].dropna().unique() if str(v).strip()]
                        st.success(f"✅ {len(load_ids_to_delete)} Load IDs found")
                        st.dataframe(pd.DataFrame(load_ids_to_delete, columns=['Load ID']), use_container_width=True, height=200)
                    else:
                        st.error("❌ 'Load Id' column not found.")

            if load_ids_to_delete:
                master_pick_df = DBManager.read_table("master_pick_data")
                lid_col_mpd    = next((c for c in (master_pick_df.columns if not master_pick_df.empty else []) if str(c).strip().lower() in ('load id', 'generated load id')), 'Load Id')
                if not master_pick_df.empty and lid_col_mpd in master_pick_df.columns:
                    preview = master_pick_df[master_pick_df[lid_col_mpd].astype(str).str.strip().isin(load_ids_to_delete)]
                    if not preview.empty:
                        st.warning(f"⚠️ {len(preview)} records will be deleted from Master_Pick_Data.")
                        show_cols = [c for c in ['Generated Load ID', 'Pallet', 'Actual Qty'] if c in preview.columns]
                        st.dataframe(preview[show_cols].astype(str), use_container_width=True, height=200)

                if st.button("🗑️ Delete by Load ID", type="primary", key="del_lid_btn"):
                    with st.spinner("Deleting..."):
                        master_pick_df = DBManager.read_table("master_pick_data", force=True)
                        lid_col_del    = next((c for c in (master_pick_df.columns if not master_pick_df.empty else []) if str(c).strip().lower() == 'generated load id'), 'Load Id')
                        deleted_pick_rows2 = pd.DataFrame()
                        deleted_pick2      = 0
                        if not master_pick_df.empty and lid_col_del in master_pick_df.columns:
                            mask_lid2          = master_pick_df[lid_col_del].astype(str).str.strip().isin(load_ids_to_delete)
                            deleted_pick_rows2 = master_pick_df[mask_lid2]
                            filtered           = master_pick_df[~mask_lid2]
                            deleted_pick2      = len(master_pick_df) - len(filtered)
                            if not DBManager._overwrite_table("master_pick_data", filtered):
                                deleted_pick_rows2, deleted_pick2 = pd.DataFrame(), 0
                                st.error("❌ Master_Pick_Data delete fail වුනා — කිසිවක් වෙනස් වුනේ නෑ.")

                        # ── Also delete from master_partial_data by Load ID ──
                        mpart_df2 = DBManager.read_table("master_partial_data", force=True)
                        deleted_partial_rows2 = pd.DataFrame()
                        if not mpart_df2.empty and 'Load ID' in mpart_df2.columns:
                            mpart_mask2           = mpart_df2['Load ID'].astype(str).str.strip().isin(load_ids_to_delete)
                            deleted_partial_rows2 = mpart_df2[mpart_mask2]
                            if not deleted_partial_rows2.empty:
                                if DBManager._overwrite_table("master_partial_data", mpart_df2[~mpart_mask2]):
                                    st.success(f"✅ {len(deleted_partial_rows2)} records deleted from Master_Partial_Data!")
                                else:
                                    deleted_partial_rows2 = pd.DataFrame()
                                    st.error("❌ Master_Partial_Data delete fail වුනා — කිසිවක් වෙනස් වුනේ නෑ.")

                        ids_str = ', '.join(load_ids_to_delete[:3]) + ('...' if len(load_ids_to_delete) > 3 else '')
                        st.success(f"✅ Load ID(s) [{ids_str}] — {deleted_pick2} records deleted from Master_Pick_Data!")
                        archived2 = _archive_to_old_history(deleted_pick_rows2, deleted_partial_rows2, reason=f"Delete by Load ID: {ids_str}")
                        if archived2 > 0:
                            st.info(f"📁 {archived2} rows archived to old_history.")
                        _cancel_load_history_picks(deleted_pick_rows2, deleted_partial_rows2)
                        show_confetti()

        with del_tab3:
            st.info("Batch ID delete කිරීමෙන් ඒ batch හි Master_Pick_Data **සහ Master_Partial_Data** records remove කර **old_history** update වේ.")
            mpd_for_batch = DBManager.read_table("master_pick_data")
            batch_col_mpd = next((c for c in (mpd_for_batch.columns if not mpd_for_batch.empty else []) if str(c).strip().lower() == 'batch id'), None)
            if not mpd_for_batch.empty and batch_col_mpd:
                available_batches_mpd = [b for b in mpd_for_batch[batch_col_mpd].dropna().unique().tolist() if str(b).strip()]
                if available_batches_mpd:
                    del_batch_id = st.selectbox("🗂️ Select Batch ID:", available_batches_mpd, key="del_batch_sel")
                    if del_batch_id:
                        preview_batch = mpd_for_batch[mpd_for_batch[batch_col_mpd].astype(str).str.strip() == str(del_batch_id).strip()]
                        if not preview_batch.empty:
                            st.warning(f"⚠️ Batch **{del_batch_id}** හි **{len(preview_batch)}** records will be deleted.")
                            bc1, bc2, bc3 = st.columns(3)
                            bc1.metric("Records", len(preview_batch))
                            load_id_col_b = next((c for c in preview_batch.columns if str(c).strip().lower() == 'generated load id'), None)
                            if load_id_col_b: bc2.metric("Load IDs", preview_batch[load_id_col_b].nunique())
                            aq_col_b = next((c for c in preview_batch.columns if str(c).strip().lower() == 'actual qty'), None)
                            if aq_col_b: bc3.metric("Total Qty", int(pd.to_numeric(preview_batch[aq_col_b], errors='coerce').sum()))
                    if st.button("🗑️ Delete by Batch ID", type="primary", key="del_batch_btn"):
                        with st.spinner("Deleting..."):
                            mpd_latest    = DBManager.read_table("master_pick_data", force=True)
                            batch_col_lat = next((c for c in (mpd_latest.columns if not mpd_latest.empty else []) if str(c).strip().lower() == 'batch id'), None)
                            deleted_batch_pick_rows = pd.DataFrame()
                            deleted_batch = 0
                            if not mpd_latest.empty and batch_col_lat:
                                mask_batch3              = mpd_latest[batch_col_lat].astype(str).str.strip() == str(del_batch_id).strip()
                                deleted_batch_pick_rows  = mpd_latest[mask_batch3]
                                filtered_batch           = mpd_latest[~mask_batch3]
                                deleted_batch            = len(mpd_latest) - len(filtered_batch)
                                if not DBManager._overwrite_table("master_pick_data", filtered_batch):
                                    deleted_batch_pick_rows, deleted_batch = pd.DataFrame(), 0
                                    st.error("❌ Master_Pick_Data delete fail වුනා — කිසිවක් වෙනස් වුනේ නෑ.")

                            # ── Also delete from master_partial_data by Batch ID ──
                            mpart_df3 = DBManager.read_table("master_partial_data", force=True)
                            deleted_batch_partial_rows = pd.DataFrame()
                            if not mpart_df3.empty and 'Batch ID' in mpart_df3.columns:
                                mpart_mask3                = mpart_df3['Batch ID'].astype(str).str.strip() == str(del_batch_id).strip()
                                deleted_batch_partial_rows = mpart_df3[mpart_mask3]
                                if not deleted_batch_partial_rows.empty:
                                    if DBManager._overwrite_table("master_partial_data", mpart_df3[~mpart_mask3]):
                                        st.success(f"✅ {len(deleted_batch_partial_rows)} records deleted from Master_Partial_Data!")
                                    else:
                                        deleted_batch_partial_rows = pd.DataFrame()
                                        st.error("❌ Master_Partial_Data delete fail වුනා — කිසිවක් වෙනස් වුනේ නෑ.")

                            st.success(f"✅ Batch **{del_batch_id}** — {deleted_batch} records deleted from Master_Pick_Data!")
                            archived3 = _archive_to_old_history(deleted_batch_pick_rows, deleted_batch_partial_rows, reason=f"Delete by Batch ID: {del_batch_id}")
                            if archived3 > 0:
                                st.info(f"📁 {archived3} rows archived to old_history.")
                            _cancel_load_history_picks(deleted_batch_pick_rows, deleted_batch_partial_rows)
                            show_confetti()
                else:
                    st.info("No Batch IDs found in Master_Pick_Data.")
            else:
                st.info("Master_Pick_Data හි data නොමැත.")

        with del_tab4:
            st.info("Pallet delete කිරීමෙන් Master_Pick_Data, Master_Partial_Data, Damage_Items වලින් records remove කර **old_history** update වේ.")
            _del_batch = DBManager.batch_read(["master_pick_data", "master_partial_data", "damage_items"])
            _mpd_pal   = _del_batch["master_pick_data"]
            _mpart_pal = _del_batch["master_partial_data"]
            _dmg_pal   = _del_batch["damage_items"]
            all_pallets_set = set()
            for _df, _col in [(_mpd_pal, 'Pallet'), (_mpart_pal, 'Pallet'), (_dmg_pal, 'Pallet')]:
                if not _df.empty and _col in _df.columns:
                    all_pallets_set.update(_df[_col].dropna().astype(str).str.strip().tolist())
            if not _mpart_pal.empty and 'Gen Pallet ID' in _mpart_pal.columns:
                all_pallets_set.update(_mpart_pal['Gen Pallet ID'].dropna().astype(str).str.strip().tolist())
            all_pallets_list = sorted([p for p in all_pallets_set if p])

            if all_pallets_list:
                del_pallet = st.selectbox("📦 Select Pallet:", all_pallets_list, key="del_pallet_sel")
                if del_pallet:
                    def _count_rows(df, col, val):
                        if df.empty or col not in df.columns: return 0
                        return len(df[df[col].astype(str).str.strip() == str(val).strip()])
                    mpd_count       = _count_rows(_mpd_pal,   'Pallet', del_pallet)
                    mpart_count     = _count_rows(_mpart_pal, 'Pallet', del_pallet)
                    mpart_gen_count = _count_rows(_mpart_pal, 'Gen Pallet ID', del_pallet) if not _mpart_pal.empty and 'Gen Pallet ID' in _mpart_pal.columns else 0
                    dmg_count       = _count_rows(_dmg_pal,   'Pallet', del_pallet)
                    st.warning(f"⚠️ Pallet **{del_pallet}** records:")
                    pc1, pc2, pc3 = st.columns(3)
                    pc1.metric("Master_Pick_Data",    mpd_count)
                    pc2.metric("Master_Partial_Data", mpart_count + mpart_gen_count)
                    pc3.metric("Damage_Items",        dmg_count)

                    if st.button("🗑️ Delete Pallet from All Tables", type="primary", key="del_pallet_btn"):
                        with st.spinner("Deleting..."):
                            results = []
                            del_pallet_pick_rows    = pd.DataFrame()
                            del_pallet_partial_rows = pd.DataFrame()

                            # 🐛 FIX: කලින් match වුනේ 0 rows වුනත් මුළු table එකම
                            # delete → re-insert වුනා (අනවශ්‍ය risk එකක්). දැන්
                            # ඇත්තටම rows match වුනොත් විතරයි rewrite කරන්නේ, තවද
                            # write එක fail වුනොත් ඒක report වේ.
                            def _apply_delete(table, filtered_df, deleted_n, label, matched_rows):
                                if deleted_n <= 0:
                                    results.append(f"{label}: 0 records")
                                    return pd.DataFrame()
                                if DBManager._overwrite_table(table, filtered_df):
                                    results.append(f"{label}: {deleted_n} records")
                                    return matched_rows
                                results.append(f"{label}: ❌ delete failed")
                                return pd.DataFrame()

                            mpd_fresh = DBManager.read_table("master_pick_data", force=True)
                            if not mpd_fresh.empty and 'Pallet' in mpd_fresh.columns:
                                mask_p4              = mpd_fresh['Pallet'].astype(str).str.strip() == str(del_pallet).strip()
                                filtered_mpd         = mpd_fresh[~mask_p4]
                                del_pallet_pick_rows = _apply_delete(
                                    "master_pick_data", filtered_mpd,
                                    len(mpd_fresh) - len(filtered_mpd),
                                    "Master_Pick_Data", mpd_fresh[mask_p4])

                            mpart_fresh = DBManager.read_table("master_partial_data", force=True)
                            if not mpart_fresh.empty:
                                # 🐛 FIX: pd.Series([True]*n) එකට default RangeIndex
                                # එකක් එනවා — df එකේ index එක වෙනස් නම් `&=` එකෙන්
                                # misalign වෙලා NaN/wrong mask එකක් හැදෙනවා.
                                mask = pd.Series(True, index=mpart_fresh.index)
                                if 'Pallet'        in mpart_fresh.columns: mask &= mpart_fresh['Pallet'].astype(str).str.strip()        != str(del_pallet).strip()
                                if 'Gen Pallet ID' in mpart_fresh.columns: mask &= mpart_fresh['Gen Pallet ID'].astype(str).str.strip() != str(del_pallet).strip()
                                filtered_mpart          = mpart_fresh[mask]
                                del_pallet_partial_rows = _apply_delete(
                                    "master_partial_data", filtered_mpart,
                                    len(mpart_fresh) - len(filtered_mpart),
                                    "Master_Partial_Data", mpart_fresh[~mask])

                            dmg_fresh = DBManager.read_table("damage_items", force=True)
                            if not dmg_fresh.empty and 'Pallet' in dmg_fresh.columns:
                                filtered_dmg = dmg_fresh[dmg_fresh['Pallet'].astype(str).str.strip() != str(del_pallet).strip()]
                                _apply_delete("damage_items", filtered_dmg,
                                              len(dmg_fresh) - len(filtered_dmg), "Damage_Items",
                                              pd.DataFrame())

                            archived4 = _archive_to_old_history(del_pallet_pick_rows, del_pallet_partial_rows, reason=f"Delete by Pallet: {del_pallet}")
                            if archived4 > 0:
                                results.append(f"old_history: {archived4} archived")
                            _cancel_load_history_picks(del_pallet_pick_rows, del_pallet_partial_rows)
                            st.success(f"✅ Pallet **{del_pallet}** deleted — {' | '.join(results)}")
                            show_confetti()
            else:
                st.info("Delete කළ හැකි Pallets නොමැත.")

    # ==========================================================================
    # TAB 7: ADMIN SETTINGS
    # ==========================================================================
    elif choice == "⚙️ Admin Settings":
        st.title("⚙️ System Administration")

        # ══════════════════════════════════════════════════════════════════════
        # 🔒 ADMIN PASSWORD GATE
        #   Password එක st.secrets["admin"]["password"] එකෙන් ගනී.
        #   Secrets එකේ නැත්නම් default එක use වේ.
        #   ⚠️ Code එකේ තියෙන password එකක් real security එකක් නෙවෙයි — repo එකට
        #   access තියෙන ඕනෑම කෙනෙකුට පේනවා. Streamlit Cloud → App settings →
        #   Secrets එකේ මේක දාන්න:
        #       [admin]
        #       password = "Isha@1996"
        # ══════════════════════════════════════════════════════════════════════
        try:
            ADMIN_PASSWORD = st.secrets["admin"]["password"]
        except Exception:
            ADMIN_PASSWORD = "Isha@1996"

        if not st.session_state.get('admin_unlocked', False):
            st.warning("🔒 මෙම කොටස protected — Admin password එක ඇතුලත් කරන්න.")
            _pw_c1, _pw_c2, _pw_c3 = st.columns([1, 1.4, 1])
            with _pw_c2:
                adm_pw = st.text_input("Admin Password", type="password", key="adm_pw_input")
                if st.button("🔓 Unlock", type="primary", use_container_width=True, key="adm_unlock_btn"):
                    if adm_pw == ADMIN_PASSWORD:
                        st.session_state['admin_unlocked'] = True
                        st.success("✅ Unlocked!")
                        st.rerun()
                    else:
                        st.error("❌ වැරදි password එකක්!")
            st.stop()

        _lk1, _lk2 = st.columns([5, 1])
        _lk1.caption("🔓 Admin section unlocked.")
        if _lk2.button("🔒 Lock", use_container_width=True, key="adm_lock_btn"):
            st.session_state['admin_unlocked'] = False
            st.rerun()

        # ── Login අයින් කළ නිසා "User Management" tab එක ඉවත් කළා ──
        adm_tab2, adm_tab3, adm_tab4 = st.tabs(
            ["🗄️ Database Management", "📜 Old History", "⬇️ Full Data Export"])

        with adm_tab2:
            st.subheader("⚠️ Database Management")
            st.warning("This will permanently delete all records from the selected table.")
            sheet_to_clear = st.selectbox("Select Data to Clear:", [
                "master_pick_data", "master_partial_data", "summary_data", "load_history",
                "damage_items", "vendor_maintain", "old_history", "old_history_master", "ALL_DATA"
            ])
            confirm = st.text_input("Type 'CONFIRM' to proceed:")
            if st.button("🗑️ Clear Selected Data", type="primary"):
                if confirm == 'CONFIRM':
                    tables = ["master_pick_data", "master_partial_data", "summary_data", "load_history",
                              "damage_items", "vendor_maintain", "old_history", "old_history_master"] if sheet_to_clear == "ALL_DATA" else [sheet_to_clear]
                    try:
                        sb = get_supabase_client()
                        for t in tables:
                            sb.table(t).delete().neq('id', -1).execute()
                            DBManager.invalidate(t)
                        st.success(f"✅ {sheet_to_clear} successfully cleared.")
                    except Exception as e:
                        st.error(f"Error: {e}")
                else:
                    st.error("Please type CONFIRM to proceed.")

            st.divider()
            st.subheader("📋 SQL Schema Reference")
            with st.expander("📄 View SQL Schemas for New Tables", expanded=False):
                st.markdown("#### `old_history` table — deleted pick & partial records archive")
                st.code("""
-- old_history: deleted records from master_pick_data & master_partial_data
CREATE TABLE old_history (
    id                    BIGSERIAL PRIMARY KEY,
    source_table          TEXT,           -- 'master_pick_data' or 'master_partial_data'
    deleted_at            TIMESTAMPTZ DEFAULT NOW(),
    deleted_by            TEXT,
    delete_reason         TEXT,
    -- master_pick_data / inventory fields
    wh_id                 TEXT,
    client_code           TEXT,
    pallet                TEXT,
    invoice_number        TEXT,
    location_id           TEXT,
    item_number           TEXT,
    description           TEXT,
    lot_number            TEXT,
    actual_qty            NUMERIC,
    unavailable_qty       NUMERIC,
    uom                   TEXT,
    status                TEXT,
    mlp                   TEXT,
    stored_attribute_id   TEXT,
    fifo_date             TEXT,
    expiration_date       TEXT,
    grn_number            TEXT,
    gate_pass_id          TEXT,
    cust_dec_no           TEXT,
    color                 TEXT,
    size                  TEXT,
    style                 TEXT,
    supplier              TEXT,
    plant                 TEXT,
    client_so             TEXT,
    client_so_line        TEXT,
    po_cust_dec           TEXT,
    customer_ref_number   TEXT,
    item_id               TEXT,
    invoice_number1       TEXT,
    transaction           TEXT,
    order_type            TEXT,
    order_number          TEXT,
    store_order_number    TEXT,
    customer_po_number    TEXT,
    partial_order_flag    TEXT,
    order_date            TEXT,
    load_id               TEXT,
    asn_number            TEXT,
    po_number             TEXT,
    supplier_hu           TEXT,
    new_item_number       TEXT,
    asn_line_number       TEXT,
    received_gross_weight NUMERIC,
    current_gross_weight  NUMERIC,
    received_net_weight   NUMERIC,
    current_net_weight    NUMERIC,
    supplier_desc         TEXT,
    cbm                   NUMERIC,
    container_type        TEXT,
    display_item_number   TEXT,
    old_item_number       TEXT,
    inventory_type        TEXT,
    type_qc               TEXT,
    vendor_name           TEXT,
    manufacture_date      TEXT,
    suom                  TEXT,
    s_qty                 NUMERIC,
    pick_id               TEXT,
    downloaded_date       TEXT,
    batch_id              TEXT,
    so_number             TEXT,
    generated_load_id     TEXT,
    country_name          TEXT,
    pick_quantity         NUMERIC,
    remark                TEXT,
    -- master_partial_data specific fields
    partial_qty           NUMERIC,
    gen_pallet_id         TEXT,
    balance_qty           NUMERIC,
    created_at            TIMESTAMPTZ DEFAULT NOW()
);
CREATE INDEX idx_old_history_pallet     ON old_history(pallet);
CREATE INDEX idx_old_history_load_id    ON old_history(generated_load_id);
CREATE INDEX idx_old_history_batch_id   ON old_history(batch_id);
CREATE INDEX idx_old_history_gen_pallet ON old_history(gen_pallet_id);
CREATE INDEX idx_old_history_source     ON old_history(source_table);
""", language="sql")

                st.markdown("#### `old_history_master` table — pallet master reference data")
                st.code("""
-- old_history_master: pallet-level reference for blank-fill in Formatted Pick Report
CREATE TABLE old_history_master (
    id              BIGSERIAL PRIMARY KEY,
    pallet          TEXT NOT NULL,
    vendor_name     TEXT,
    invoice_number  TEXT,
    fifo_date       TEXT,
    grn_number      TEXT,
    client_so       TEXT,
    supplier_hu     TEXT,
    supplier        TEXT,
    lot_number      TEXT,
    style           TEXT,
    color           TEXT,
    size            TEXT,
    client_so_2     TEXT,
    uploaded_by     TEXT,
    uploaded_at     TIMESTAMPTZ DEFAULT NOW(),
    created_at      TIMESTAMPTZ DEFAULT NOW()
);
CREATE UNIQUE INDEX idx_old_history_master_pallet ON old_history_master(pallet);
""", language="sql")

        with adm_tab3:
            st.subheader("📜 Old History — Pallet Master Reference")
            st.info("Pallet reference data upload කරන්න. Formatted Pick Report generate වෙද්දී blank/nan fields සඳහා මෙම data use කරේ.")

            oh_sub1, oh_sub2 = st.tabs(["📤 Upload Master Reference", "📋 View / Search Records"])

            with oh_sub1:
                st.caption("Excel file columns: **Pallet**, Vendor Name, Invoice Number, Fifo Date, Grn Number, Client So, Supplier Hu, Supplier, Lot Number, Style, Color, Size, Client So 2")
                oh_file = st.file_uploader("Upload Old History Master Excel", type=['csv', 'xlsx'], key="oh_uploader")
                if oh_file:
                    oh_preview = pd.read_csv(oh_file) if oh_file.name.endswith('.csv') else pd.read_excel(oh_file)
                    oh_preview.columns = [str(c).strip() for c in oh_preview.columns]
                    st.dataframe(oh_preview.head(20).astype(str), use_container_width=True)
                    st.caption(f"Total rows: {len(oh_preview)}")

                    oh_col_l = {c.lower(): c for c in oh_preview.columns}
                    pallet_oh_col = oh_col_l.get('pallet')
                    if not pallet_oh_col:
                        st.error("❌ 'Pallet' column not found in uploaded file.")
                    else:
                        if st.button("💾 Save to old_history_master", type="primary", key="oh_save_btn"):
                            with st.spinner("Saving..."):
                                OH_FIELD_MAP = {
                                    'pallet': 'pallet', 'vendor name': 'vendor_name',
                                    'invoice number': 'invoice_number', 'fifo date': 'fifo_date',
                                    'grn number': 'grn_number', 'client so': 'client_so',
                                    'supplier hu': 'supplier_hu', 'supplier': 'supplier',
                                    'lot number': 'lot_number', 'style': 'style',
                                    'color': 'color', 'size': 'size', 'client so 2': 'client_so_2',
                                }
                                rows_oh = []
                                for _, r in oh_preview.iterrows():
                                    db_row = {'uploaded_by': current_user}
                                    for app_col, db_col in OH_FIELD_MAP.items():
                                        src_col = oh_col_l.get(app_col)
                                        if src_col:
                                            val = r.get(src_col, None)
                                            db_row[db_col] = sv(val) or None
                                    if db_row.get('pallet'):
                                        rows_oh.append(db_row)

                                if rows_oh:
                                    try:
                                        sb = get_supabase_client()
                                        # Upsert by pallet (unique index)
                                        chunk_size = 500
                                        for i in range(0, len(rows_oh), chunk_size):
                                            sb.table('old_history_master').upsert(
                                                rows_oh[i:i+chunk_size], on_conflict='pallet'
                                            ).execute()
                                        DBManager.invalidate('old_history_master')
                                        st.success(f"✅ {len(rows_oh)} records saved to old_history_master!")
                                        show_confetti()
                                    except Exception as _oh_err:
                                        st.error(f"❌ Save error: {_oh_err}")
                                else:
                                    st.warning("No valid rows found (Pallet column empty?).")

            with oh_sub2:
                st.caption("old_history_master table view & search")
                col_oh1, col_oh2 = st.columns([3, 1])
                oh_search = col_oh1.text_input("🔍 Search by Pallet:", key="oh_search")
                if col_oh2.button("🔄 Refresh", key="oh_refresh"):
                    DBManager.invalidate('old_history_master')

                try:
                    oh_view_df = DBManager.read_table("old_history_master")
                    if not oh_view_df.empty:
                        if oh_search.strip():
                            oh_view_df = oh_view_df[
                                oh_view_df.get('Pallet', oh_view_df.get('pallet', pd.Series())).astype(str)
                                .str.contains(oh_search.strip(), case=False, na=False)
                            ]
                        st.metric("Records", len(oh_view_df))
                        st.dataframe(oh_view_df.astype(str), use_container_width=True)
                        out_oh = io.BytesIO()
                        with pd.ExcelWriter(out_oh, engine='xlsxwriter') as writer:
                            oh_view_df.to_excel(writer, sheet_name='Old_History_Master', index=False)
                        st.download_button("⬇️ Download old_history_master", data=out_oh.getvalue(),
                            file_name=f"Old_History_Master_{datetime.now().strftime('%Y%m%d')}.xlsx",
                            mime="application/vnd.ms-excel")
                    else:
                        st.info("old_history_master records නොමැත. Upload tab හි data add කරන්න.")
                except Exception as _oh_view_err:
                    st.warning(f"old_history_master read error: {_oh_view_err}")

        # ══════════════════════════════════════════════════════════════════════
        # ⬇️ FULL DATA EXPORT — System DB එකේ සියලු tables එක Excel එකකට
        # ══════════════════════════════════════════════════════════════════════
        with adm_tab4:
            st.subheader("⬇️ Full Database Export")
            st.caption("System එකේ DB tables වල සම්පූර්ණ data එකක් download කරගන්න. "
                       "Excel එකේ table එකකට sheet එකක් බැගින් එනවා.")

            ALL_DB_TABLES = [
                "master_pick_data", "master_partial_data", "load_history", "summary_data",
                "damage_items", "vendor_maintain", "inventory_status",
                "old_history", "old_history_master",
            ]
            SHEET_NAME_MAP = {
                "master_pick_data":    "Master_Pick_Data",
                "master_partial_data": "Master_Partial_Data",
                "load_history":        "Load_History",
                "summary_data":        "Summary_Data",
                "damage_items":        "Damage_Items",
                "vendor_maintain":     "Vendor_Maintain",
                "inventory_status":    "Inventory_Status",
                "old_history":         "Old_History",
                "old_history_master":  "Old_History_Master",
            }
            EXCEL_ROW_LIMIT = 1_048_575        # header row එකට 1ක් අඩු කරලා

            exp_c1, exp_c2 = st.columns([3, 1])
            sel_tables = exp_c1.multiselect(
                "Export කරන Tables:", ALL_DB_TABLES, default=ALL_DB_TABLES,
                key="exp_tables")
            exp_fmt = exp_c2.radio("Format", ["Excel (.xlsx)", "CSV (.zip)"], key="exp_fmt")

            st.caption("⚡ Table ලොකු නම් Excel එක හදන්න වෙලාවක් යනවා — ඒ වගේ වෙලාවට "
                       "**CSV (.zip)** වේගවත් සහ row limit එකකුත් නෑ.")

            # ── Row counts (quick preview — මුළු table එක download කරන්නේ නෑ) ──
            if st.button("🔢 Row Counts බලන්න", key="exp_counts_btn"):
                with st.spinner("Counting..."):
                    cnt_rows = []
                    for t in sel_tables:
                        try:
                            cnt_rows.append({'Table': t,
                                             'Rows': DBManager.count_rows(t, force=True)})
                        except Exception as _ce:
                            cnt_rows.append({'Table': t, 'Rows': f'error: {_ce}'})
                if cnt_rows:
                    cdf = pd.DataFrame(cnt_rows)
                    st.dataframe(cdf.astype(str), use_container_width=True)
                    try:
                        st.metric("Total Rows", f"{int(pd.to_numeric(cdf['Rows'], errors='coerce').fillna(0).sum()):,}")
                    except Exception:
                        pass

            st.divider()

            if not sel_tables:
                st.info("Export කරන්න table එකක් හෝ තෝරන්න.")
            elif st.button("📦 Generate Full Export", type="primary",
                           use_container_width=True, key="exp_gen_btn"):

                exported, skipped, total_rows = {}, [], 0
                prog = st.progress(0.0, text="Starting...")

                for i, t in enumerate(sel_tables):
                    prog.progress(i / max(len(sel_tables), 1), text=f"Reading **{t}** ...")
                    try:
                        # force=True → cache නොව අලුත්ම data එක
                        df_t = DBManager.read_table(t, force=True)
                    except Exception as _re_:
                        skipped.append((t, str(_re_)))
                        continue
                    if df_t is None or df_t.empty:
                        skipped.append((t, "empty / no rows"))
                        continue
                    exported[t] = df_t
                    total_rows += len(df_t)

                prog.progress(1.0, text="Building file...")

                if not exported:
                    prog.empty()
                    st.warning("⚠️ Export කරන්න data නෑ.")
                    if skipped:
                        st.dataframe(pd.DataFrame(
                            [{'Table': a, 'Reason': b} for a, b in skipped]).astype(str),
                            use_container_width=True)
                else:
                    stamp = datetime.now().strftime('%Y%m%d_%H%M%S')

                    if exp_fmt.startswith("CSV"):
                        # ── ZIP of CSVs ──
                        import zipfile
                        zbuf = io.BytesIO()
                        with zipfile.ZipFile(zbuf, 'w', zipfile.ZIP_DEFLATED) as zf:
                            for t, df_t in exported.items():
                                zf.writestr(f"{t}.csv", df_t.to_csv(index=False))
                            zf.writestr("_export_info.txt",
                                        f"Exported: {datetime.now():%Y-%m-%d %H:%M:%S}\n"
                                        + "\n".join(f"{t}: {len(d)} rows"
                                                    for t, d in exported.items()))
                        prog.empty()
                        st.success(f"✅ Tables **{len(exported)}** · Rows **{total_rows:,}** ready.")
                        st.download_button(
                            "⬇️ Download Full DB Export (ZIP)", data=zbuf.getvalue(),
                            file_name=f"WMS_Full_DB_{stamp}.zip", mime="application/zip",
                            use_container_width=True, type="primary")
                    else:
                        # ── Single Excel workbook, sheet per table ──
                        xbuf = io.BytesIO()
                        truncated = []
                        with pd.ExcelWriter(xbuf, engine='xlsxwriter') as writer:
                            wb_e = writer.book
                            hdr_e = wb_e.add_format({'bold': True, 'bg_color': '#1a1a1a',
                                                     'font_color': '#fff', 'border': 1,
                                                     'font_size': 10})
                            # ── Index sheet (මුලින්ම) ──
                            ws_i = wb_e.add_worksheet('_Index')
                            b_e = wb_e.add_format({'bold': True, 'font_size': 11})
                            n_e = wb_e.add_format({'font_size': 11, 'num_format': '#,##0'})
                            ws_i.set_column(0, 0, 30); ws_i.set_column(1, 1, 26)
                            ws_i.set_column(2, 2, 14)
                            ws_i.write(0, 0, 'Table', hdr_e)
                            ws_i.write(0, 1, 'Sheet', hdr_e)
                            ws_i.write(0, 2, 'Rows', hdr_e)
                            for ri, (t, df_t) in enumerate(exported.items(), 1):
                                ws_i.write(ri, 0, t, b_e)
                                ws_i.write(ri, 1, SHEET_NAME_MAP.get(t, t)[:31])
                                ws_i.write(ri, 2, len(df_t), n_e)
                            _last = len(exported) + 2
                            ws_i.write(_last, 0, 'Exported At', b_e)
                            ws_i.write(_last, 1, datetime.now().strftime('%Y-%m-%d %H:%M:%S'))
                            ws_i.write(_last + 1, 0, 'Total Rows', b_e)
                            ws_i.write(_last + 1, 1, total_rows, n_e)

                            for t, df_t in exported.items():
                                sheet = re.sub(r'[\[\]\:\*\?\/\\]', '_',
                                               SHEET_NAME_MAP.get(t, t))[:31]
                                out_t = df_t
                                if len(df_t) > EXCEL_ROW_LIMIT:
                                    out_t = df_t.head(EXCEL_ROW_LIMIT)
                                    truncated.append((t, len(df_t)))
                                out_t.astype(str).to_excel(writer, sheet_name=sheet, index=False)
                                ws_t = writer.sheets[sheet]
                                for ci, cn in enumerate(out_t.columns):
                                    ws_t.write(0, ci, str(cn), hdr_e)
                                    ws_t.set_column(ci, ci, 16)
                                ws_t.freeze_panes(1, 0)

                        prog.empty()
                        st.success(f"✅ Tables **{len(exported)}** · Rows **{total_rows:,}** ready.")
                        if truncated:
                            st.warning("⚠️ Excel එකේ sheet එකකට rows 1,048,575ක සීමාවක් තියෙනවා. "
                                       "මේ tables truncate වුනා — සම්පූර්ණ data එකට **CSV (.zip)** "
                                       f"use කරන්න: {', '.join(f'{a} ({b:,})' for a, b in truncated)}")
                        st.download_button(
                            "⬇️ Download Full DB Export (Excel)", data=xbuf.getvalue(),
                            file_name=f"WMS_Full_DB_{stamp}.xlsx",
                            mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                            use_container_width=True, type="primary")

                    summ_c1, summ_c2 = st.columns(2)
                    summ_c1.dataframe(pd.DataFrame(
                        [{'Table': t, 'Rows': len(d)} for t, d in exported.items()]).astype(str),
                        use_container_width=True)
                    if skipped:
                        summ_c2.dataframe(pd.DataFrame(
                            [{'Skipped Table': a, 'Reason': b} for a, b in skipped]).astype(str),
                            use_container_width=True)
                    show_confetti()




footer_branding()
