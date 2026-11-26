# -*- coding: utf-8 -*-
"""
pet_delete_diag.py — Diag hapus pet dari inventory via TCP (tanpa mod),
versi PANEL (repo skydev-v3). Dipindah dari repo loop 2026-11-26 atas
perintah Bartes (v1 loop: pet_delete_diag_loop_v1.py di workspace).

Dua mode:
  - LIST (tanpa PET_IDS / CONFIRM != 1): baca SELURUH daftar pet
    (pagination PageRequest + NextPageKey, maks 10 halaman x 100),
    tanpa menghapus apa pun. Dipakai halaman Delete Pet di panel.
  - DELETE (PET_IDS + CONFIRM=1): hapus pet SATU PER SATU berurutan
    dalam satu koneksi, tiap pet dicatat hasilnya sendiri (berhasil /
    ditolak / tanpa respons), lalu daftar ulang untuk verifikasi
    tiap pet benar-benar hilang. Pet yang gagal tidak memblokir
    pet berikutnya.

Temuan dump (dump_3_n5ic.cs, game 1.94.x):
  PetRequestEventId.DeletePet = 17; PetResponseEventId.DeletePetResponse = 22.
  DeletePetRequest (protobuf): f1 EventId (varint, 17),
    f2 OwnerId (string, UUID pemilik), f3 PetId (string, UUID instance).
  DeletePetResponse: f1 EventId (22), f2 PetId, f3 Success (bool),
    f4 Wallet (Money), f5 Reward (Money; f1 = Coins).
  Wire: 08 11 12 <len ownerId> <ownerId> 1A <len petId> <petId>
  (pola sama seperti ActivatePetRequest yang sudah terbukti di
  crazyrun_maxpet_diag.py). Respons bisa lambat (~11-27 dtk, pola
  probe lain) — tunggu maks 20 dtk per pet, berhenti lebih awal
  begitu DeletePetResponse pet itu tiba; send yang timeout pun bisa
  tetap diproses server, jadi kebenaran akhir = daftar ulang,
  JANGAN kirim ulang membabi-buta.

PENGAMAN:
  - Pet HARUS ada di daftar segar yang baru dibaca di run yang sama.
  - Tanpa FORCE=1, tolak per pet: telur (stage 0/1), pet MAX stage 4,
    dan bentuk spesial (stage >= 5 / XP negatif). Panel mengirim
    FORCE=1 hanya bila pilihan pengguna memang memuat pet terlindung
    DAN sudah dikonfirmasi di dialog panel (yang menyebutkannya).
  - OwnerId tidak ada di respons GetPetsResponse langsung (terbukti
    run 45808582142) — diambil dari payload JWT login (fallback).
"""
import argparse
import asyncio
import json
import os
import time

import lookup_uuid as L
import pet_list_diag as PL


def build_delete_pet_request(owner_id, pet_id):
    """DeletePetRequest: f1 EventId=17, f2 OwnerId, f3 PetId."""
    out = b"\x08" + L.varint(17)
    o = owner_id.encode("utf-8")
    out += b"\x12" + L.varint(len(o)) + o
    p = pet_id.encode("utf-8")
    out += b"\x1a" + L.varint(len(p)) + p
    return out


def _jwt_user_id(user_jwt):
    """Ambil userId dari payload JWT login (klaim userId/sub/dll)."""
    try:
        import base64
        parts = user_jwt.split(".")
        payload = parts[1] + "=" * (-len(parts[1]) % 4)
        data = json.loads(base64.urlsafe_b64decode(payload))
        for key in ("userId", "sub", "uid", "user_id", "id"):
            if data.get(key):
                return str(data[key])
    except Exception:
        pass
    return None


def _money_coins(raw):
    """Parse Money -> jumlah Coins (f1 varint). None bila tak terbaca."""
    try:
        for fno, wt, v in PL._raw_fields(bytes(raw)):
            if fno == 1 and wt == 0:
                return v
    except Exception:
        pass
    return None


def parse_delete_response(data):
    """Parse DeletePetResponse dari payload RoomEvent. Kembalikan dict
    atau None bila f1 != 22."""
    resp = {"event_id": None, "pet_id": None, "success": None,
            "wallet_hex": None, "reward_hex": None, "reward_coins": None}
    for fno, wt, v in PL._raw_fields(bytes(data)):
        if fno == 1 and wt == 0:
            if v != 22:
                return None
            resp["event_id"] = v
        elif fno == 2 and wt == 2:
            try:
                resp["pet_id"] = bytes(v).decode("utf-8")
            except Exception:
                resp["pet_id"] = bytes(v).hex()
        elif fno == 3 and wt == 0:
            resp["success"] = bool(v)
        elif fno == 4 and wt == 2:
            resp["wallet_hex"] = bytes(v).hex()
        elif fno == 5 and wt == 2:
            resp["reward_hex"] = bytes(v).hex()
            resp["reward_coins"] = _money_coins(bytes(v))
    if resp["event_id"] != 22:
        return None
    return resp


async def delete_diag_once(session, email, password, device_id,
                           pet_ids, confirm, force):
    hasil = {"email": email,
             "mode": "delete" if (pet_ids and confirm == "1") else "list_only",
             "pet_ids": list(pet_ids), "pet_id": pet_ids[0] if pet_ids else None,
             "pets_before": [], "pets_after": [], "pages": 0,
             "results": [], "verified_gone": {},
             "error": None, "events": {}}
    user_jwt, alloc = await L.login_and_allocate(email, password, device_id,
                                                 session)
    if not alloc:
        hasil["error"] = "login/alokasi gagal"
        return hasil
    jwt_owner = _jwt_user_id(user_jwt)
    print(f"[*] owner dari JWT login: {'ada' if jwt_owner else 'TIDAK ketemu'}")
    host, port = L.find_host_port(alloc)
    if not host or not port:
        hasil["error"] = "host/port tidak ketemu di allocation"
        return hasil
    print(f"[*] alokasi OK: {host}:{port}")
    sock, _pid = L.tcp_connect(host, port)
    if sock is None:
        hasil["error"] = "TCP connect gagal"
        return hasil

    def _catat(frame, sink, seen, holder):
        name, data = PL.decode_room_event(frame)
        if name is None or not data:
            return
        hasil["events"][name] = hasil["events"].get(name, 0) + 1
        pets, _ok, _err, nxt = PL.extract_pets_from_page_response(data)
        if nxt:
            holder["next"] = nxt
        for p in pets:
            if p["pet_id"] not in seen:
                sink.append(p)
                seen.add(p["pet_id"])
        pets2, _ok2, _err2 = PL.extract_pet_from_getpets_response(data)
        for p in pets2:
            if p["pet_id"] not in seen:
                sink.append(p)
                seen.add(p["pet_id"])

    def _daftar_semua(label):
        """Baca semua halaman daftar pet (ikut NextPageKey bila ada).
        Kembalikan (pets, jumlah_halaman)."""
        pets = []
        seen = set()
        key = ""
        seen_keys = set()
        pages = 0
        for _page in range(10):
            req = PL.build_pet_page_request(page_size=100, page_key=key)
            print(f"[*] {label}: PageRequest key={key!r} via RoomEvent 'pet' ...")
            sock.sendall(L.build_room_event_varint("pet", req))
            holder = {}
            frames = fr.drain(6)
            pages += 1
            before = len(pets)
            for f in frames:
                _catat(f, pets, seen, holder)
            print(f"[*] {label}: halaman {pages}: {len(frames)} frame, "
                  f"+{len(pets) - before} pet baru (total {len(pets)}).")
            nxt = holder.get("next")
            if nxt and nxt != key and nxt not in seen_keys:
                seen_keys.add(nxt)
                key = nxt
                continue
            break
        return pets, pages

    def _tunggu_respons(pet_id, detik=20):
        """Drain bertahap sampai DeletePetResponse pet ini tiba
        (maks `detik`). Kembalikan resp dict atau None."""
        for _ in range(detik // 2):
            frames = fr.drain(2)
            for f in frames:
                name, data = PL.decode_room_event(f)
                if name is None or not data:
                    continue
                hasil["events"][name] = hasil["events"].get(name, 0) + 1
                resp = parse_delete_response(data)
                if resp is not None and resp.get("pet_id") == pet_id:
                    return resp
        return None

    try:
        sock.sendall(L.build_login_frame(user_jwt))
    except Exception as exc:
        hasil["error"] = f"kirim login frame gagal: {exc}"
        return hasil
    fr = PL.FrameReader(sock)
    print("[*] tunggu jendela login (tbugv/JoinedRoom, maks 3 dtk)...")
    got, closed = fr.read_until(
        lambda f: PL._is_tbugv(f) or PL._is_joinedroom(f), 3)
    if closed:
        hasil["error"] = "koneksi tertutup saat tunggu login"
        return hasil
    if got is not None and PL._is_tbugv(got):
        print("[*] tbugv diterima — observasi 1 dtk lagi.")
        time.sleep(1)

    # --- daftar SEBELUM ---
    before, pages = _daftar_semua("daftar SEBELUM")
    hasil["pets_before"] = before
    hasil["pages"] = pages
    for p in before:
        print(f"    - id={p['pet_id']} type={p['type']} stage={p.get('stage')} "
              f"xp={p.get('xp', 0)} name={p['display_name']!r}")

    # --- gerbang: tanpa PET_IDS + CONFIRM=1, berhenti di daftar ---
    if hasil["mode"] != "delete":
        print("[*] mode list-only (PET_IDS kosong atau CONFIRM != 1) — "
              "TIDAK mengirim hapus.")
        return hasil

    # --- hapus SATU PER SATU ---
    for pet_id in pet_ids:
        rec = {"pet_id": pet_id, "sent": False, "success": None,
               "refused": None, "response": None, "reward_coins": None}
        hasil["results"].append(rec)
        target = next((p for p in before if p["pet_id"] == pet_id), None)
        if target is None:
            rec["refused"] = "pet_id tidak ada di daftar segar run ini"
            print(f"[!] {pet_id}: DITOLAK — {rec['refused']}")
            continue
        stage = target.get("stage")
        xp = target.get("xp", 0)
        if force != "1":
            if stage is None or stage in (0, 1):
                rec["refused"] = "telur (stage 0/1) — perlu FORCE=1"
            elif stage == 4:
                rec["refused"] = "pet MAX stage 4 — perlu FORCE=1"
            elif stage >= 5 or xp < 0:
                rec["refused"] = "bentuk spesial (stage>=5/XP negatif) — perlu FORCE=1"
            if rec["refused"]:
                print(f"[!] {pet_id}: DITOLAK — {rec['refused']} "
                      f"(stage={stage} xp={xp})")
                continue
        owner_id = target.get("owner_id") or jwt_owner or ""
        if not owner_id:
            rec["refused"] = "owner_id kosong dan JWT tidak membawa userId"
            print(f"[!] {pet_id}: DITOLAK — {rec['refused']}")
            continue
        req = build_delete_pet_request(owner_id, pet_id)
        print(f"[*] kirim DeletePetRequest SEKALI via RoomEvent 'pet' "
              f"({len(req)} B): {req.hex()}")
        try:
            sock.sendall(L.build_room_event_varint("pet", req))
        except Exception as exc:
            rec["refused"] = f"kirim DeletePetRequest gagal: {exc}"
            print(f"[!] {pet_id}: {rec['refused']}")
            continue
        rec["sent"] = True
        resp = _tunggu_respons(pet_id, 20)
        if resp is None:
            print(f"[*] {pet_id}: tidak ada DeletePetResponse dalam 20 dtk — "
                  "verifikasi lewat daftar ulang (send timeout bisa tetap "
                  "diproses server).")
        else:
            rec["response"] = resp
            rec["success"] = resp["success"]
            rec["reward_coins"] = resp["reward_coins"]
            print(f"[+] {pet_id}: DeletePetResponse success={resp['success']} "
                  f"reward_coins={resp['reward_coins']}")
        time.sleep(2)

    # --- daftar SESUDAH (kebenaran akhir) ---
    after, pages2 = _daftar_semua("daftar SESUDAH")
    hasil["pets_after"] = after
    hasil["pages"] = max(pages, pages2)
    after_ids = {p["pet_id"] for p in after}
    for rec in hasil["results"]:
        if rec["sent"]:
            rec["verified_gone"] = rec["pet_id"] not in after_ids
            hasil["verified_gone"][rec["pet_id"]] = rec["verified_gone"]
    print(f"[+] verifikasi: {len(before)} -> {len(after)} pet; "
          f"hilang terverifikasi: {hasil['verified_gone']}")
    try:
        sock.close()
    except Exception:
        pass
    return hasil


def _kirim_hasil_cepat(email, result):
    secret = os.getenv("PET_RESULT_SECRET", "")
    if not secret:
        return
    try:
        import urllib.request
        data = json.dumps({"kind": "petdelete", "email": email,
                           "result": result, "secret": secret}).encode()
        req = urllib.request.Request(
            "https://pkxd.shop/api/pet-result", data=data, method="POST")
        req.add_header("Content-Type", "application/json")
        with urllib.request.urlopen(req, timeout=20) as resp:
            resp.read()
        print("[+] hasil cepat terkirim ke /api/pet-result")
    except Exception as exc:
        print(f"[*] kirim hasil cepat gagal (log tetap jadi fallback): {exc}")


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--email", default=os.getenv("PETDELETE_EMAIL", ""))
    ap.add_argument("--password", default=os.getenv("PETDELETE_PASSWORD", ""))
    ap.add_argument("--device-id",
                    default=os.getenv("PETDELETE_DEVICE_ID", "")
                    or "9f31c2d4-probe-device")
    ap.add_argument("--pet-ids", default=os.getenv("PETDELETE_PET_IDS", ""))
    ap.add_argument("--pet-id", default=os.getenv("PETDELETE_PET_ID", ""))
    ap.add_argument("--confirm", default=os.getenv("PETDELETE_CONFIRM", "0"))
    ap.add_argument("--force", default=os.getenv("PETDELETE_FORCE", "0"))
    args = ap.parse_args()
    if not args.email or not args.password:
        print("[!] email/password bot wajib diisi.")
        return 1
    pet_ids = [p.strip() for p in args.pet_ids.split(",") if p.strip()]
    if args.pet_id.strip() and args.pet_id.strip() not in pet_ids:
        pet_ids.append(args.pet_id.strip())
    # Jaga urutan + buang duplikat.
    pet_ids = list(dict.fromkeys(pet_ids))
    print(f"[*] Diag Pet Delete (panel) — bot {args.email} | "
          f"{len(pet_ids)} pet | confirm={args.confirm} force={args.force}")
    L.QUIET = False
    t0 = time.time()
    async with L.AsyncSession(impersonate="chrome110",
                              verify=False) as session:
        hasil = await delete_diag_once(
            session, args.email, args.password, args.device_id,
            pet_ids, args.confirm, args.force)
    print("=" * 56)
    print("HASIL PET DELETE DIAG")
    print(f"  Mode: {hasil['mode']} | halaman daftar: {hasil['pages']}")
    for rec in hasil["results"]:
        print(f"  - {rec['pet_id']}: sent={rec['sent']} "
              f"success={rec['success']} refused={rec['refused']} "
              f"reward={rec['reward_coins']} "
              f"verified_gone={rec.get('verified_gone')}")
    print(f"  Jumlah pet: {len(hasil['pets_before'])} -> "
          f"{len(hasil['pets_after'])}")
    print(f"  RoomEvent: {hasil['events']} | error: {hasil['error']}")
    print(f"  Waktu total: {time.time() - t0:.0f} detik")
    print("=" * 56)
    result = {
        "mode": hasil["mode"], "email": hasil["email"],
        "pet_ids": hasil["pet_ids"], "pet_id": hasil["pet_id"],
        "results": hasil["results"],
        "verified_gone": hasil["verified_gone"],
        "count_before": len(hasil["pets_before"]),
        "count_after": len(hasil["pets_after"]),
        "pages": hasil["pages"],
        "error": hasil["error"],
        "pets_before": [
            {"pet_id": p["pet_id"], "type": p["type"],
             "display_name": p["display_name"], "owner_id": p["owner_id"],
             "stage": p.get("stage"), "xp": p.get("xp", 0)}
            for p in hasil["pets_before"]
        ],
        "pets_after": [
            {"pet_id": p["pet_id"], "type": p["type"],
             "display_name": p["display_name"],
             "stage": p.get("stage"), "xp": p.get("xp", 0)}
            for p in hasil["pets_after"]
        ],
    }
    print("PETDELETE_JSON: " + json.dumps(result, ensure_ascii=False))
    _kirim_hasil_cepat(hasil["email"], result)
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
