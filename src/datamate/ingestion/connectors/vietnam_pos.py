"""Vietnam SME POS Connectors: KiotViet (OAuth2 REST) & Sapo (Admin API) -> Normalized CSVs -> IngestPipeline."""

from __future__ import annotations

import csv
import io
import re
from typing import Any

import httpx

from datamate.ingestion.connectors.base import FetchedDataset

_STORE_SLUG_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{1,60}$")


def _dicts_to_csv_bytes(rows: list[dict[str, Any]], columns: list[str]) -> bytes:
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=columns, extrasaction="ignore")
    writer.writeheader()
    for r in rows:
        writer.writerow({c: ("" if r.get(c) is None else r.get(c)) for c in columns})
    return buf.getvalue().encode("utf-8-sig")


class KiotVietConnector:
    """KiotViet Public API connector (OAuth2 client_credentials -> invoices, invoice items, products, customers)."""

    kind = "kiotviet"
    TOKEN_URL = "https://id.kiotviet.vn/connect/token"
    API_BASE = "https://public.kiotapi.com"

    def __init__(
        self,
        *,
        timeout_seconds: float = 30.0,
        max_pages: int = 20,
        page_size: int = 100,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self.timeout_seconds = timeout_seconds
        self.max_pages = max_pages
        self.page_size = page_size
        self._transport = transport

    def validate_config(self, config: dict[str, Any]) -> dict[str, Any]:
        retailer = str(config.get("retailer") or "").strip()
        client_id = str(config.get("client_id") or "").strip()
        client_secret = str(config.get("client_secret") or "").strip()
        if not retailer or not _STORE_SLUG_RE.match(retailer):
            raise ValueError("Thiếu hoặc sai định dạng tên gian hàng KiotViet (`retailer`).")
        if not client_id or not client_secret:
            raise ValueError("Cần nhập đủ `client_id` và `client_secret` từ trang Thiết lập Kết nối API của KiotViet.")
        resources = config.get("resources") or ["invoices", "products", "customers"]
        allowed = {"invoices", "products", "customers"}
        clean_res = [r for r in resources if r in allowed] or ["invoices", "products"]
        return {
            "retailer": retailer,
            "client_id": client_id,
            "client_secret": client_secret,
            "resources": clean_res,
        }

    def _paginate(self, client: httpx.Client, endpoint: str, headers: dict[str, str]) -> list[dict[str, Any]]:
        items: list[dict[str, Any]] = []
        current = 0
        for _ in range(self.max_pages):
            resp = client.get(
                f"{self.API_BASE}/{endpoint}",
                headers=headers,
                params={"pageSize": self.page_size, "currentItem": current},
            )
            if resp.status_code != 200:
                raise RuntimeError(f"KiotViet API '/{endpoint}' lỗi HTTP {resp.status_code}: {resp.text[:200]}")
            data = resp.json()
            batch = data.get("data") or []
            if not batch:
                break
            items.extend(batch)
            total = int(data.get("total") or len(items))
            current += len(batch)
            if current >= total:
                break
        return items

    def fetch(self, config: dict[str, Any]) -> FetchedDataset:
        clean = self.validate_config(config)
        client_kwargs: dict[str, Any] = {"timeout": self.timeout_seconds}
        if self._transport is not None:
            client_kwargs["transport"] = self._transport

        files: list[tuple[str, bytes]] = []
        with httpx.Client(**client_kwargs) as client:
            tok_resp = client.post(
                self.TOKEN_URL,
                data={
                    "scopes": "PublicApi.Access",
                    "grant_type": "client_credentials",
                    "client_id": clean["client_id"],
                    "client_secret": clean["client_secret"],
                },
                headers={"Content-Type": "application/x-www-form-urlencoded"},
            )
            if tok_resp.status_code != 200:
                raise PermissionError(
                    f"Xác thực KiotViet OAuth2 thất bại (HTTP {tok_resp.status_code}). Kiểm tra lại client_id/client_secret."
                )
            access_token = tok_resp.json().get("access_token")
            if not access_token:
                raise PermissionError("KiotViet không trả về access_token.")

            headers = {
                "Retailer": clean["retailer"],
                "Authorization": f"Bearer {access_token}",
            }

            if "invoices" in clean["resources"]:
                raw_inv = self._paginate(client, "invoices", headers)
                inv_rows: list[dict[str, Any]] = []
                item_rows: list[dict[str, Any]] = []
                for inv in raw_inv:
                    inv_rows.append(
                        {
                            "ma_hoa_don": inv.get("code") or inv.get("id"),
                            "ngay_ban": inv.get("purchaseDate") or inv.get("createdDate"),
                            "chi_nhanh": inv.get("branchName") or inv.get("branchId"),
                            "ma_khach_hang": inv.get("customerCode") or inv.get("customerId"),
                            "ten_khach_hang": inv.get("customerName"),
                            "tong_tien_hang": inv.get("total"),
                            "giam_gia": inv.get("discount", 0),
                            "khach_da_tra": inv.get("totalPayment", 0),
                            "trang_thai": inv.get("statusValue") or inv.get("status"),
                        }
                    )
                    for idx, d in enumerate(inv.get("invoiceDetails") or [], start=1):
                        item_rows.append(
                            {
                                "ma_hoa_don": inv.get("code") or inv.get("id"),
                                "dong_so": idx,
                                "ngay_ban": inv.get("purchaseDate") or inv.get("createdDate"),
                                "chi_nhanh": inv.get("branchName") or inv.get("branchId"),
                                "ma_hang": d.get("productCode") or d.get("productId"),
                                "ten_hang": d.get("productName"),
                                "so_luong": d.get("quantity"),
                                "don_gia": d.get("price"),
                                "giam_gia_dong": d.get("discount", 0),
                                "thanh_tien": d.get("subTotal"),
                            }
                        )
                if inv_rows:
                    files.append(
                        (
                            "hoa_don_kiotviet.csv",
                            _dicts_to_csv_bytes(
                                inv_rows,
                                [
                                    "ma_hoa_don",
                                    "ngay_ban",
                                    "chi_nhanh",
                                    "ma_khach_hang",
                                    "ten_khach_hang",
                                    "tong_tien_hang",
                                    "giam_gia",
                                    "khach_da_tra",
                                    "trang_thai",
                                ],
                            ),
                        )
                    )
                if item_rows:
                    files.append(
                        (
                            "chi_tiet_hoa_don_kiotviet.csv",
                            _dicts_to_csv_bytes(
                                item_rows,
                                [
                                    "ma_hoa_don",
                                    "dong_so",
                                    "ngay_ban",
                                    "chi_nhanh",
                                    "ma_hang",
                                    "ten_hang",
                                    "so_luong",
                                    "don_gia",
                                    "giam_gia_dong",
                                    "thanh_tien",
                                ],
                            ),
                        )
                    )

            if "products" in clean["resources"]:
                raw_prod = self._paginate(client, "products", headers)
                prod_rows = [
                    {
                        "ma_hang": p.get("code") or p.get("id"),
                        "ten_hang": p.get("fullName") or p.get("name"),
                        "nhom_hang": p.get("categoryName"),
                        "gia_ban": p.get("basePrice"),
                        "don_vi_tinh": p.get("unit"),
                        "dang_kinh_doanh": p.get("isActive", True),
                    }
                    for p in raw_prod
                ]
                if prod_rows:
                    files.append(
                        (
                            "san_pham_kiotviet.csv",
                            _dicts_to_csv_bytes(
                                prod_rows,
                                ["ma_hang", "ten_hang", "nhom_hang", "gia_ban", "don_vi_tinh", "dang_kinh_doanh"],
                            ),
                        )
                    )

            if "customers" in clean["resources"]:
                raw_cust = self._paginate(client, "customers", headers)
                cust_rows = [
                    {
                        "ma_khach_hang": c.get("code") or c.get("id"),
                        "ten_khach_hang": c.get("name"),
                        "dien_thoai": c.get("contactNumber"),
                        "dia_chi": c.get("address"),
                        "nhom_khach": c.get("groups"),
                        "cong_no": c.get("debt", 0),
                    }
                    for c in raw_cust
                ]
                if cust_rows:
                    files.append(
                        (
                            "khach_hang_kiotviet.csv",
                            _dicts_to_csv_bytes(
                                cust_rows,
                                ["ma_khach_hang", "ten_khach_hang", "dien_thoai", "dia_chi", "nhom_khach", "cong_no"],
                            ),
                        )
                    )

        if not files:
            raise ValueError("KiotViet không trả về dữ liệu nào cho gian hàng này.")
        return FetchedDataset(
            files=files,
            source_summary=f"KiotViet ({clean['retailer']}, {len(files)} bảng)",
        )


class SapoConnector:
    """Sapo Admin REST API connector (orders, line_items, products -> CSVs -> IngestPipeline)."""

    kind = "sapo"

    def __init__(
        self,
        *,
        timeout_seconds: float = 30.0,
        max_pages: int = 20,
        limit: int = 100,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self.timeout_seconds = timeout_seconds
        self.max_pages = max_pages
        self.limit = limit
        self._transport = transport

    def validate_config(self, config: dict[str, Any]) -> dict[str, Any]:
        store = str(config.get("store_domain") or "").strip().lower()
        store = store.removeprefix("https://").removeprefix("http://").split("/")[0]
        if store.endswith(".mysapo.net"):
            store = store[: -len(".mysapo.net")]
        if not store or not _STORE_SLUG_RE.match(store):
            raise ValueError("Thiếu hoặc sai tên cửa hàng Sapo (ví dụ: 'myshop' hoặc 'myshop.mysapo.net').")
        access_token = str(config.get("access_token") or "").strip()
        if not access_token:
            raise ValueError("Cần nhập `access_token` (X-Sapo-Access-Token) của Sapo.")
        return {
            "store_domain": store,
            "access_token": access_token,
            "resources": config.get("resources") or ["orders", "products"],
        }

    def fetch(self, config: dict[str, Any]) -> FetchedDataset:
        clean = self.validate_config(config)
        base_url = f"https://{clean['store_domain']}.mysapo.net/admin"
        headers = {"X-Sapo-Access-Token": clean["access_token"], "Accept": "application/json"}
        client_kwargs: dict[str, Any] = {"timeout": self.timeout_seconds}
        if self._transport is not None:
            client_kwargs["transport"] = self._transport

        files: list[tuple[str, bytes]] = []
        with httpx.Client(**client_kwargs) as client:
            if "orders" in clean["resources"]:
                orders_all: list[dict[str, Any]] = []
                for page in range(1, self.max_pages + 1):
                    r = client.get(
                        f"{base_url}/orders.json",
                        headers=headers,
                        params={"page": page, "limit": self.limit},
                    )
                    if r.status_code in (401, 403):
                        raise PermissionError("Xác thực Sapo thất bại (HTTP 401/403). Kiểm tra lại access_token.")
                    if r.status_code != 200:
                        raise RuntimeError(f"Sapo API orders lỗi HTTP {r.status_code}.")
                    batch = r.json().get("orders") or []
                    if not batch:
                        break
                    orders_all.extend(batch)
                    if len(batch) < self.limit:
                        break
                ord_rows = [
                    {
                        "ma_don": o.get("code") or o.get("id"),
                        "ngay_tao": o.get("created_on") or o.get("issued_at"),
                        "chi_nhanh": o.get("location_id"),
                        "kenh_ban": o.get("channel") or o.get("source_id"),
                        "tong_tien": o.get("total"),
                        "giam_gia": o.get("total_discount", 0),
                        "trang_thai": o.get("status"),
                        "trang_thai_thanh_toan": o.get("payment_status"),
                    }
                    for o in orders_all
                ]
                if ord_rows:
                    files.append(
                        (
                            "don_hang_sapo.csv",
                            _dicts_to_csv_bytes(
                                ord_rows,
                                [
                                    "ma_don",
                                    "ngay_tao",
                                    "chi_nhanh",
                                    "kenh_ban",
                                    "tong_tien",
                                    "giam_gia",
                                    "trang_thai",
                                    "trang_thai_thanh_toan",
                                ],
                            ),
                        )
                    )
        if not files:
            raise ValueError("Sapo không trả về dữ liệu đơn hàng nào.")
        return FetchedDataset(
            files=files,
            source_summary=f"Sapo ({clean['store_domain']}.mysapo.net, {len(files)} bảng)",
        )
