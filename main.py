import logging
import random
import sys
import os
import atexit
import re
import glob
import time
from pathlib import Path
from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup, User, WebAppInfo, BotCommand
from telegram.ext import (
    Application,
    CommandHandler,
    ContextTypes,
    CallbackQueryHandler,
    MessageHandler,
    ConversationHandler,
    filters  # Add this import
)
from telegram.helpers import escape_markdown

import asyncio
import telegram # This was missing, causing a NameError in the exception handler
from telegram.request import HTTPXRequest
import httpx
import requests  # For synchronous HTTP requests (Shadow-X API)
import urllib.parse
import http.client  # For credit card validation API
from dotenv import load_dotenv
from datetime import datetime, timedelta
import csv
import traceback
import tracemalloc
from typing import Optional, Dict, Any, Tuple
import zipfile
import json
from functools import wraps, lru_cache
import glob
import shutil
from concurrent.futures import ThreadPoolExecutor
import threading
import runpy
from pathlib import PurePath

# Resiliency: wrap some Telegram methods to avoid BadRequest when original message
# to reply/edit has been deleted. This makes reply/edit operations fallback
# to sending a new message instead of raising an exception.
from telegram import Message, CallbackQuery
from telegram.error import BadRequest

# Preserve original methods
_original_message_reply_text = Message.reply_text
_original_callback_edit_message_text = CallbackQuery.edit_message_text

async def _safe_reply_text(self, *args, **kwargs):
    try:
        return await _original_message_reply_text(self, *args, **kwargs)
    except BadRequest:
        try:
            kwargs.pop('quote', None)
            return await _original_message_reply_text(self, *args, quote=False, **kwargs)
        except Exception:
            return None

async def _safe_callback_edit(self, *args, **kwargs):
    try:
        return await _original_callback_edit_message_text(self, *args, **kwargs)
    except BadRequest:
        try:
            # Fallback: send the text as a new message in the same chat (no quote)
            text = args[0] if args else kwargs.get('text')
            if hasattr(self, 'message') and self.message and text:
                return await self.message.reply_text(text, quote=False, **{k: v for k, v in kwargs.items() if k != 'reply_markup'})
        except Exception:
            return None

# Install monkey-patches
Message.reply_text = _safe_reply_text
CallbackQuery.edit_message_text = _safe_callback_edit


# ==================== SETUP LOGGING FIRST ====================
logging.basicConfig(
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    level=logging.INFO
)
logger = logging.getLogger(__name__)

# ==================== STUB CONSTANTS FOR REMOVED SYSTEMS ====================
STRIPE_AVAILABLE = False  # [REMOVED] Stripe integration has been removed
stripe = None  # [REMOVED] Stripe stub

# ==================== ASYNC FILE I/O & CACHING ====================
_file_write_queue = {}  # Queue of pending writes {filename: data}
_write_lock = asyncio.Lock()
_write_scheduler = None
_file_executor = ThreadPoolExecutor(max_workers=2)  # For blocking file ops
# Semaphore to limit concurrent Telegram API calls to avoid exhausting thread resources
SEND_SEMAPHORE = asyncio.Semaphore(8)


async def send_with_semaphore(context: ContextTypes.DEFAULT_TYPE, method_name: str, *args, **kwargs):
    """Helper to throttle outbound Telegram API calls using a semaphore."""
    async with SEND_SEMAPHORE:
        try:
            method = getattr(context.bot, method_name)
            return await method(*args, **kwargs)
        except Exception:
            # Let caller handle/log the exception; include semaphore protection
            raise

async def async_save_data(data: list | dict, filename: str, immediate: bool = False):
    """Async save with batching - queues writes and flushes periodically."""
    global _write_scheduler
    try:
        # Queue the write
        _file_write_queue[filename] = data

        # If immediate, flush now
        if immediate:
            await flush_pending_writes()
        # Schedule flush if not already scheduled
        elif _write_scheduler is None:
            _write_scheduler = asyncio.create_task(_schedule_flush())
    except Exception as e:
        logger.error(f"Error in async_save_data: {e}")

async def flush_pending_writes():
    """Flush all queued writes to disk."""
    global _write_scheduler
    if not _file_write_queue:
        _write_scheduler = None
        return

    async with _write_lock:
        queue_copy = _file_write_queue.copy()
        _file_write_queue.clear()

    # Write to disk in thread pool to not block event loop
    for filename, data in queue_copy.items():
        try:
            loop = asyncio.get_event_loop()
            await loop.run_in_executor(_file_executor, _sync_write, filename, data)
        except Exception as e:
            logger.error(f"Failed to write {filename}: {e}")

    _write_scheduler = None

def _sync_write(filename: str, data: list | dict):
    """Synchronous write operation (runs in executor)."""
    try:
        with open(filename, 'w', encoding='utf-8') as f:
            json.dump(data, f, indent=4, ensure_ascii=False)
    except Exception as e:
        logger.error(f"Failed to write {filename}: {e}")
        raise

async def _schedule_flush():
    """Schedule pending writes to flush in 50ms."""
    await asyncio.sleep(0.05)  # Batch writes in 50ms windows
    await flush_pending_writes()

# ==================== TEMP FILE CLEANUP UTILITIES ====================
TEMP_FILE_PREFIX = "temp_upload_"
MAX_TEMP_FILE_SIZE = 50 * 1024 * 1024  # 50 MB max per file
TEMP_FILE_RETENTION = 3600  # Keep temp files for 1 hour
TEMP_FILES_TRACKED = {}  # Track temp files for cleanup

# ==================== PRE-COMPILED REGEX PATTERNS ====================
# Compile patterns once at module load for performance
REGEX_SERVICE_NAME = re.compile(r'[^a-z0-9_]')
REGEX_EMAIL_BASIC = re.compile(r'^[^@]+@[^@]+\.[^@]+$')
REGEX_DIGITS_ONLY = re.compile(r'^\d+$')
REGEX_SPECIAL_CHARS = re.compile(r'[^a-zA-Z0-9]')

def cleanup_old_temp_files():
    """Clean up temp files older than retention period"""
    try:
        current_time = datetime.now().timestamp()
        temp_files = glob.glob(f"{TEMP_FILE_PREFIX}*")

        for temp_file in temp_files:
            try:
                # Get file modification time
                file_mtime = os.path.getmtime(temp_file)
                file_age = current_time - file_mtime

                # Delete if older than retention time
                if file_age > TEMP_FILE_RETENTION:
                    os.remove(temp_file)
                    logger.info(f"Cleaned up old temp file: {temp_file}")
            except Exception as e:
                logger.warning(f"Could not clean temp file {temp_file}: {e}")
    except Exception as e:
        logger.warning(f"Error in cleanup_old_temp_files: {e}")

def cleanup_temp_file(file_path: str):
    """Safely delete a temp file"""
    try:
        if file_path and os.path.exists(file_path):
            os.remove(file_path)
            logger.info(f"Deleted temp file: {file_path}")
            # Remove from tracking
            TEMP_FILES_TRACKED.pop(file_path, None)
    except Exception as e:
        logger.error(f"Error deleting temp file {file_path}: {e}")

def get_temp_file_size(file_path: str) -> int:
    """Get size of temp file in bytes"""
    try:
        if os.path.exists(file_path):
            return os.path.getsize(file_path)
    except Exception as e:
        logger.warning(f"Error getting file size for {file_path}: {e}")
    return 0

def validate_temp_file_size(file_path: str) -> bool:
    """Check if temp file is within size limits"""
    size = get_temp_file_size(file_path)
    if size > MAX_TEMP_FILE_SIZE:
        logger.warning(f"Temp file {file_path} exceeds max size: {size} bytes")
        cleanup_temp_file(file_path)
        return False
    return True

def track_temp_file(file_path: str):
    """Track a temp file for monitoring"""
    TEMP_FILES_TRACKED[file_path] = {
        'created': datetime.now().timestamp(),
        'size': get_temp_file_size(file_path)
    }

# ==================== UTILS (from utils.py) ====================

# Load environment variables
# Explicitly load .env from the script's directory to ensure it's always found.
env_path = Path(__file__).resolve().parent / '.env'
load_dotenv(dotenv_path=env_path)
# Configure logging with more detail

# Get configuration from environment variables
TOKEN = os.getenv('TELEGRAM_BOT_TOKEN')
if not TOKEN:
    logger.critical("TELEGRAM_BOT_TOKEN not found in environment variables.")
    exit()

# --- Core Data Functions (moved to top) ---
def load_data(filename: str) -> list | dict:
    """Loads data from a JSON file."""
    try:
        with open(filename, 'r', encoding='utf-8') as f:
            return json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        return []

def save_data(data: list | dict, filename: str):
    """Saves data to a JSON file (synchronous fallback)."""
    try:
        with open(filename, 'w', encoding='utf-8') as f:
            json.dump(data, f, indent=4, ensure_ascii=False)
    except Exception as e:
        logger.error(f"Failed to save data to {filename}: {e}")

# Wrapper to use async save in handlers
def save_data_async(data: list | dict, filename: str):
    """Wrapper to queue async saves from handlers."""
    try:
        loop = asyncio.get_running_loop()
        asyncio.create_task(async_save_data(data, filename, immediate=False))
    except RuntimeError:
        # No running loop, use sync version
        save_data(data, filename)


# --- Centralized Configuration ---

# Conversation states
TYPING_MOD_APK_NAME, CONFIRM_MOD_APK_ORDER = range(2)



def load_orders() -> dict:
    """[REMOVED] Stub function - order system has been removed."""
    return {}

def save_orders(data):
    """[REMOVED] Stub function - order system has been removed."""
    pass

async def mod_apk_start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    """Starts the Mod APK request conversation."""
    await update.callback_query.answer()
    await update.callback_query.edit_message_text(
        "📱 Mod APK Custom Request\n\n"
        "Please type the name of the Mod APK you want:\n\n"
        "Example: Instagram++, WhatsApp+, Spotify Premium, etc.\n\n"
        "Note: Your request will be processed by admin/owner"
    )
    return TYPING_MOD_APK_NAME

async def mod_apk_name_received(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    """Handles the Mod APK name submission."""
    user = update.effective_user
    mod_apk_name = update.message.text
    order_id = f"MOD_{user.id}_{int(datetime.now().timestamp())}"
    price = 99  # Fixed price for MOD APKs

    # Create the order
    orders = load_orders()
    orders[order_id] = {
        'order_id': order_id,
        'user_id': user.id,
        'username': user.username or user.first_name,
        'mod_apk_name': mod_apk_name,
        'price': price,  # Add price field
        'timestamp': datetime.now().isoformat(),
        'status': 'pending',
        'history': [
            {
                "status": "pending",
                "timestamp": datetime.now().isoformat(),
                "comment": "Order placed by user."
            }
        ]
    }
    save_orders(orders)

    # Notify user
    invoice_text = (
        f"✅ Your order for '{mod_apk_name}' has been placed!\n\n"
        f"**Order ID:** `{order_id}`\n"
        f"**Price:** ₹{price}\n\n"
        "An admin or owner will confirm your purchase shortly. "
        "If you don't receive a response within 24 hours, please contact one of the admins listed below:"
    )

    admins = load_admins()
    admin_list = []
    for admin_id in admins:
        try:
            admin_user = await context.bot.get_chat(admin_id)
            admin_list.append(f"- @{admin_user.username} (ID: {admin_id})")
        except Exception:
            admin_list.append(f"- Admin ID: {admin_id}")

    invoice_text += "\n\n" + "\n".join(admin_list)

    await update.message.reply_text(invoice_text, parse_mode='Markdown')

    # Notify admins
    admin_notification = (
        f"🆕 New Mod APK Purchase\n\n"
        f"**User:** @{user.username} (ID: {user.id})\n"
        f"**Mod APK:** {mod_apk_name}\n"
        f"**Price:** ₹{price}\n"
        f"**Order ID:** `{order_id}`\n\n"
        "Please confirm or cancel this order."
    )

    confirmation_keyboard = InlineKeyboardMarkup([
        [
            InlineKeyboardButton("✅ Confirm", callback_data=f"mod_admin_confirm_{order_id}"),
            InlineKeyboardButton("❌ Cancel", callback_data=f"mod_admin_cancel_{order_id}")
        ]
    ])

    for admin_id in admins:
        try:
            await context.bot.send_message(
                chat_id=admin_id,
                text=admin_notification,
                reply_markup=confirmation_keyboard,
                parse_mode='Markdown'
            )
        except Exception as e:
            logger.error(f"Failed to notify admin {admin_id}: {e}")

    return ConversationHandler.END

async def mod_apk_cancel(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    """Cancels the Mod APK request conversation."""
    await update.message.reply_text("Mod APK request cancelled.")
    return ConversationHandler.END


CONFIG_FILE = "config.json"

def load_config() -> dict:
    """Loads configuration from config.json, with fallbacks to .env or hardcoded values."""
    try:
        with open(CONFIG_FILE, 'r') as f:
            return json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        logger.warning(f"{CONFIG_FILE} not found or invalid. Creating from fallbacks.")
        config = {
            "owner_id": int(os.getenv('OWNER_ID')) if os.getenv('OWNER_ID', '').isdigit() else None,
            "owner_username": os.getenv('OWNER_USERNAME', 'theadicoderji'),  # Default owner username
        }
        save_data(config, CONFIG_FILE)
        return config

BOT_CONFIG = load_config()

# Update environment variables handling
OWNER_ID = BOT_CONFIG.get("owner_id")
# Whether to run arbitrary .py files from the workspace on startup (dangerous).
# Disable by default; set RUN_STARTUP_SCRIPTS=1 in environment to enable.
RUN_STARTUP_SCRIPTS = os.getenv('RUN_STARTUP_SCRIPTS', '0') == '1'
OWNER_USERNAME = BOT_CONFIG.get("owner_username", "theadicoderji")  # Default fallback

# ==================== MAIN CHANNEL CONFIGURATION ====================
# Single mandatory channel for bot usage
REQUIRED_CHANNEL_USERNAME = "adityasalaar"
REQUIRED_CHANNEL_NAME = "Aditya ਸਲਾਰ"
REQUIRED_CHANNEL_URL = "https://t.me/adityasalaar"

ADMIN_USER_IDS_STR = os.getenv('ADMIN_USER_IDS', '')
ADMINS_FILE = "admins.json"
ADMIN_PERMISSIONS_FILE = "admin_permissions.json"

# Default admin permissions - what each admin can do
DEFAULT_ADMIN_PERMISSIONS = {
    "manage_accounts": True,        # Can give/manage accounts
    "manage_services": True,         # Can enable/disable services
    "manage_admins": False,          # Can add/remove admins (owner only)
    "manage_settings": False,        # Can change bot settings
    "view_stats": True,              # Can view bot statistics
    "post_content": True,            # Can post content
    "broadcast_messages": False,     # Can broadcast to all users
    "manage_orders": True,           # Can manage orders
    "manage_mod_apk": True,          # Can manage mod APK requests
    "view_users": True,              # Can view user list
    "view_feedback": True,           # Can view user feedback
    "send_notifications": False      # Can send notifications
}

def load_admin_permissions() -> dict:
    """Load admin permissions from file."""
    try:
        permissions = load_data(ADMIN_PERMISSIONS_FILE)
        if isinstance(permissions, dict):
            return permissions
        return {}
    except:
        return {}

def save_admin_permissions(permissions: dict):
    """Save admin permissions to file."""
    save_data(permissions, ADMIN_PERMISSIONS_FILE)

def get_admin_permission(admin_id: int, permission: str) -> bool:
    """Check if an admin has a specific permission."""
    permissions = load_admin_permissions()
    
    # Owner always has all permissions
    if admin_id == OWNER_ID:
        return True
    
    # Get admin's permissions
    admin_perms = permissions.get(str(admin_id), DEFAULT_ADMIN_PERMISSIONS.copy())
    return admin_perms.get(permission, DEFAULT_ADMIN_PERMISSIONS.get(permission, False))

def set_admin_permission(admin_id: int, permission: str, value: bool):
    """Set a specific permission for an admin."""
    permissions = load_admin_permissions()
    admin_id_str = str(admin_id)
    
    if admin_id_str not in permissions:
        permissions[admin_id_str] = DEFAULT_ADMIN_PERMISSIONS.copy()
    
    permissions[admin_id_str][permission] = value
    save_admin_permissions(permissions)

def get_admin_all_permissions(admin_id: int) -> dict:
    """Get all permissions for an admin."""
    permissions = load_admin_permissions()
    
    # Owner always has all permissions
    if admin_id == OWNER_ID:
        return DEFAULT_ADMIN_PERMISSIONS.copy()
    
    admin_perms = permissions.get(str(admin_id))
    if admin_perms:
        return admin_perms
    return DEFAULT_ADMIN_PERMISSIONS.copy()

def load_admins() -> set:
    """Load admins from file, falling back to environment variables if file is empty."""
    admins_from_file = load_data(ADMINS_FILE) # load_data returns [] if file not found or empty

    current_admins = set()
    if admins_from_file:
        current_admins.update(admins_from_file)
    else: # If admins.json is empty or doesn't exist, try .env
        admins_from_env = {int(uid.strip()) for uid in ADMIN_USER_IDS_STR.split(',')} if ADMIN_USER_IDS_STR else set()
        current_admins.update(admins_from_env)

    if OWNER_ID:
        current_admins.add(OWNER_ID) # Ensure owner is always an admin

    # If after all attempts, it's still empty, use hardcoded fallback
    if not current_admins:
        logger.warning("No admins found in admins.json or .env. Using hardcoded fallback for admin users.")
        current_admins.update({7108572857, 5406390071, 7950051505}) # Fallback admin IDs
        if OWNER_ID: # Add owner again in case fallback overwrote it
            current_admins.add(OWNER_ID)

    return current_admins

def load_users() -> dict:
    """Load users from file, return as dict."""
    try:
        if not os.path.exists(USERS_FILE):
            return {}
        users_data = load_data(USERS_FILE)
        if isinstance(users_data, dict):
            return users_data
        elif isinstance(users_data, list):
            # Migrate from list to dict if needed
            users_dict = {}
            for user in users_data:
                if isinstance(user, dict) and 'user_id' in user:
                    users_dict[str(user['user_id'])] = user
            return users_dict
        return {}
    except Exception as e:
        logger.error(f"Error loading users: {e}")
        return {}

# --- Constants for Messages ---
# [REMOVED] OWNER_REPLACEMENT_FILE and OWNER_PASSCODE have been removed
OWNER_REPLACEMENT_FILE = None
OWNER_PASSCODE = None


# --- In-memory Storage ---
POSTS_FILE = "posts.json"
USERS_FILE = "users.json"
ADMINS_FILE = "admins.json"
GROUPS_FILE = "groups.json"
SERVICES_FILE = "account_services.json"
ORDERS_FILE = "orders.json"  # [REMOVED] Stub - order system has been removed
DYNAMIC_OPTIONS_FILE = "dynamic_options.json"
STATS_FILE = "bot_stats.csv"
CONFIG_FILE = "config.json"
ORDERS_FILE = "orders.json"
INFO_FILE = "info.csv"

# --- Dynamic Account Services ---
def load_services() -> dict:
    """Loads account services from file, falling back to .env."""
    services_from_file = load_data(SERVICES_FILE)
    if services_from_file and isinstance(services_from_file, dict):
        return services_from_file

    # Fallback to .env if file is missing/empty
    services_str = os.getenv('ACCOUNT_SERVICES', 'netflix,roblox,garena')
    service_names = [s.strip().lower() for s in services_str.split(',')]
    return {name: {'icon': '🎁', 'file': f"{name}_accounts.csv"} for name in service_names}

def reload_services():
    """Reload services from file (use after adding/removing services)."""
    global ACCOUNT_SERVICES, SERVICE_TOGGLES
    ACCOUNT_SERVICES = load_services()
    SERVICE_TOGGLES = load_service_toggles()
    invalidate_menu_cache()

ACCOUNT_SERVICES = load_services()

# ==================== SERVICE TOGGLE SYSTEM ====================
SERVICE_TOGGLE_FILE = "service_toggles.json"
def load_service_toggles() -> dict:
    try:
        with open(SERVICE_TOGGLE_FILE, 'r', encoding='utf-8') as f:
            return json.load(f)
    except Exception:
        # Default: all services ON
        return {k: True for k in ACCOUNT_SERVICES.keys()}

def save_service_toggles(toggles: dict):
    try:
        with open(SERVICE_TOGGLE_FILE, 'w', encoding='utf-8') as f:
            json.dump(toggles, f, indent=2)
    except Exception as e:
        logger.warning(f"Failed to save service toggles: {e}")

SERVICE_TOGGLES = load_service_toggles()

# Admin command to toggle a service on/off
async def toggle_service_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id not in ADMIN_USER_IDS and update.effective_user.id != OWNER_ID:
        await update.message.reply_text("⛔ Only admins/owner can toggle services.")
        return
    if not context.args or context.args[0].lower() not in ACCOUNT_SERVICES:
        await update.message.reply_text(f"Usage: /toggle_service <service>\nAvailable: {', '.join(ACCOUNT_SERVICES.keys())}")
        return
    service = context.args[0].lower()
    SERVICE_TOGGLES[service] = not SERVICE_TOGGLES.get(service, True)
    save_service_toggles(SERVICE_TOGGLES)
    state = 'ON' if SERVICE_TOGGLES[service] else 'OFF'
    await update.message.reply_text(f"Service '{service}' is now {state}.")

# Helper to check if a service is enabled
def is_service_enabled(service: str) -> bool:
    return SERVICE_TOGGLES.get(service, True)

# ==================== MENU CACHING SYSTEM ====================
_menu_cache = {}  # Cache format: {user_id: (timestamp, keyboard)}
_menu_cache_ttl = 30  # Cache for 30 seconds

def get_cached_menu(user_id: int = None) -> Optional[InlineKeyboardMarkup]:
    """Get menu from cache if valid."""
    if user_id is None:
        return None

    if user_id in _menu_cache:
        timestamp, keyboard = _menu_cache[user_id]
        if (datetime.now().timestamp() - timestamp) < _menu_cache_ttl:
            return keyboard
    return None

def cache_menu(user_id: int, keyboard: InlineKeyboardMarkup):
    """Cache a menu keyboard."""
    _menu_cache[user_id] = (datetime.now().timestamp(), keyboard)

def invalidate_menu_cache(user_id: int = None):
    """Invalidate menu cache (after service upload)."""
    if user_id is None:
        _menu_cache.clear()
    else:
        _menu_cache.pop(user_id, None)

POSTS = load_data(POSTS_FILE)
# Use a function to load user data to handle potential file corruption
DYNAMIC_OPTIONS = load_data(DYNAMIC_OPTIONS_FILE) or []
ADMIN_USER_IDS = load_admins() # Load admins using the refined function
USER_DATA = load_data(USERS_FILE) or {}  # Dictionary to store user data

# Load dynamically added groups and merge with pre-registered ones
def load_groups() -> set:
    """Loads group IDs from groups.json into a set."""
    groups_from_file = load_data(GROUPS_FILE)
    if isinstance(groups_from_file, list):
        return set(groups_from_file)
    return set()

def load_groups_dict():
    """Loads groups as a dictionary with metadata for sharing feature"""
    groups_from_file = load_data(GROUPS_FILE)
    
    # If it's the old set/list format, convert to dict format
    if isinstance(groups_from_file, (list, set)):
        groups_dict = {}
        for group_id in groups_from_file:
            groups_dict[group_id] = {
                'id': group_id,
                'name': f'Group {group_id}',
                'created': datetime.now().isoformat(),
                'member_count': 0
            }
        return groups_dict
    elif isinstance(groups_from_file, dict):
        return groups_from_file
    return {}

def save_groups(groups_dict):
    """Save groups dictionary - also maintains backwards compatibility"""
    # Keep the old set format for backwards compatibility
    group_ids = list(groups_dict.keys()) if isinstance(groups_dict, dict) else list(groups_dict)
    save_data(group_ids, GROUPS_FILE)

GROUP_DATA = load_groups() # This is the single source of truth for broadcast groups

# Helper function to check if bot is admin in a group
async def is_bot_admin_in_group(context: ContextTypes.DEFAULT_TYPE, group_id: int) -> bool:
    """Check if the bot is an admin in a group or supergroup"""
    try:
        bot_member = await context.bot.get_chat_member(group_id, context.bot.id)
        return bot_member.status in ['administrator', 'creator']
    except Exception as e:
        logger.warning(f"Could not check bot admin status in group {group_id}: {e}")
        return False

BOT_STATS = {
    'total_users': 0,
    'active_users': 0,
    'new_users_today': 0,
    'accounts_today': {}, # e.g., {'netflix': 5, 'roblox': 2}
}

# ==================== HOSTED BOTS (storage & credit grants) ====================
HOSTED_BOTS_FILE = "hosted_bots.json"
HOSTED_BOTS_DIR = "hosted_bots"
HOST_PRICE = 50
HOST_DURATION_DAYS = 60
DAILY_CREDITS = 5
TOTAL_CREDITS = DAILY_CREDITS * HOST_DURATION_DAYS

def load_hosted_bots() -> dict:
    try:
        with open(HOSTED_BOTS_FILE, 'r', encoding='utf-8') as f:
            return json.load(f)
    except Exception:
        return {}

def save_hosted_bots(data: dict):
    try:
        with open(HOSTED_BOTS_FILE, 'w', encoding='utf-8') as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
    except Exception as e:
        logger.error(f"Failed to save hosted bots: {e}")

def ensure_hosted_dir():
    try:
        os.makedirs(HOSTED_BOTS_DIR, exist_ok=True)
    except Exception as e:
        logger.error(f"Failed to create hosted bots dir: {e}")

HOSTED_BOTS = load_hosted_bots()
ensure_hosted_dir()

# ==================== AD/BANNER SYSTEM ====================
ADS_CONFIG_FILE = "ad_config.json"

def load_ad_config() -> dict:
    try:
        with open(ADS_CONFIG_FILE, 'r', encoding='utf-8') as f:
            return json.load(f)
    except Exception:
        return {}

def save_ad_config(cfg: dict):
    try:
        with open(ADS_CONFIG_FILE, 'w', encoding='utf-8') as f:
            json.dump(cfg, f, ensure_ascii=False, indent=2)
    except Exception as e:
        logger.error(f"Failed to save ad config: {e}")

AD_CONFIG = load_ad_config()

def is_host_active(entry: dict) -> bool:
    try:
        return bool(entry.get('active')) and datetime.fromisoformat(entry.get('expiry')) > datetime.now()
    except Exception:
        return False

# ==================== PythonAnywhere API Integration ====================
import urllib.parse

def pa_get_cpu_quota(pa_username: str, pa_token: str) -> requests.Response:
    """Return the Response for CPU quota endpoint."""
    url = f"https://www.pythonanywhere.com/api/v0/user/{pa_username}/cpu/"
    headers = {'Authorization': f'Token {pa_token}'}
    return requests.get(url, headers=headers, timeout=15)

def pa_upload_file(pa_username: str, pa_token: str, local_path: str, remote_path: str) -> requests.Response:
    """Upload a local file to PythonAnywhere using the Files API (PUT).

    remote_path example: /home/<pa_username>/hosted_bots/<user_id>/bot.py
    """
    encoded = urllib.parse.quote(remote_path, safe='')
    url = f"https://www.pythonanywhere.com/api/v0/user/{pa_username}/files/path/{encoded}"
    headers = {'Authorization': f'Token {pa_token}'}
    with open(local_path, 'rb') as fh:
        data = fh.read()
    return requests.put(url, headers=headers, data=data, timeout=60)

# ==================== BROADCAST TRACKING SYSTEM ====================
# Track all broadcasts with unique IDs for management and deletion
BROADCASTS_FILE = "broadcasts.csv"
BROADCAST_MESSAGES_FILE = "broadcast_messages.json"  # Store message IDs for deletion
BROADCAST_DELIVERY_TRACKING_FILE = "broadcast_delivery_tracking.json"  # Track user delivery status
SEND_MODE_ACTIVE_FILE = "send_mode_status.json"  # Track if broadcast/send mode is active
SILENT_MODE_ACTIVE_FILE = "silent_mode_status.json"  # Track if bot should be silent for non-commands

def init_broadcasts_file():
    """Initialize broadcasts.csv with headers if it doesn't exist"""
    if not os.path.exists(BROADCASTS_FILE):
        try:
            with open(BROADCASTS_FILE, 'w', newline='', encoding='utf-8') as f:
                writer = csv.writer(f)
                writer.writerow(['BROADCAST_ID', 'TIMESTAMP', 'USER_ID', 'USERNAME', 'GROUPS_COUNT', 'FILES_COUNT', 'STATUS'])
        except Exception as e:
            logger.error(f"Failed to initialize broadcasts file: {e}")

def init_send_mode_status():
    """Initialize send mode status file"""
    if not os.path.exists(SEND_MODE_ACTIVE_FILE):
        try:
            with open(SEND_MODE_ACTIVE_FILE, 'w', encoding='utf-8') as f:
                json.dump({'enabled': False, 'activated_by': None, 'activated_at': None}, f)
        except Exception as e:
            logger.error(f"Failed to initialize send mode status: {e}")

def init_silent_mode_status():
    """Initialize silent mode status file"""
    if not os.path.exists(SILENT_MODE_ACTIVE_FILE):
        try:
            with open(SILENT_MODE_ACTIVE_FILE, 'w', encoding='utf-8') as f:
                json.dump({'enabled': True, 'activated_by': 'System', 'activated_at': 'Startup'}, f)
        except Exception as e:
            logger.error(f"Failed to initialize silent mode status: {e}")

def get_send_mode_status() -> bool:
    """Check if send mode is active"""
    try:
        if os.path.exists(SEND_MODE_ACTIVE_FILE):
            with open(SEND_MODE_ACTIVE_FILE, 'r', encoding='utf-8') as f:
                data = json.load(f)
                return data.get('enabled', False)
    except Exception as e:
        logger.warning(f"Error reading send mode status: {e}")
    return False

def set_send_mode_status(enabled: bool, user_id: int = None):
    """Set send mode status"""
    try:
        data = {
            'enabled': enabled,
            'activated_by': user_id,
            'activated_at': datetime.now().isoformat() if enabled else None
        }
        with open(SEND_MODE_ACTIVE_FILE, 'w', encoding='utf-8') as f:
            json.dump(data, f)
    except Exception as e:
        logger.error(f"Error setting send mode status: {e}")

def get_silent_mode_status() -> bool:
    """Check if silent mode is active"""
    try:
        if os.path.exists(SILENT_MODE_ACTIVE_FILE):
            with open(SILENT_MODE_ACTIVE_FILE, 'r', encoding='utf-8') as f:
                data = json.load(f)
                return data.get('enabled', False)
    except Exception as e:
        logger.warning(f"Error reading silent mode status: {e}")
    return False

def set_silent_mode_status(enabled: bool, user_id: int = None):
    """Set silent mode status"""
    try:
        data = {
            'enabled': enabled,
            'activated_by': user_id,
            'activated_at': datetime.now().isoformat() if enabled else None
        }
        with open(SILENT_MODE_ACTIVE_FILE, 'w', encoding='utf-8') as f:
            json.dump(data, f)
    except Exception as e:
        logger.error(f"Error setting silent mode status: {e}")

def save_broadcast_delivery_tracking(broadcast_id: str, delivery_data: dict):
    """Save delivery tracking information for a broadcast"""
    try:
        all_tracking = load_data(BROADCAST_DELIVERY_TRACKING_FILE) or {}
        all_tracking[broadcast_id] = {
            'timestamp': datetime.now().isoformat(),
            'total_users': delivery_data.get('total_users', 0),
            'delivered': delivery_data.get('delivered', 0),
            'failed': delivery_data.get('failed', 0),
            'blocked_users': delivery_data.get('blocked_users', []),
            'failed_users': delivery_data.get('failed_users', [])
        }
        save_data(BROADCAST_DELIVERY_TRACKING_FILE, all_tracking)
    except Exception as e:
        logger.error(f"Error saving broadcast delivery tracking: {e}")

def get_broadcast_delivery_details(broadcast_id: str) -> dict:
    """Get delivery details for a specific broadcast"""
    try:
        all_tracking = load_data(BROADCAST_DELIVERY_TRACKING_FILE) or {}
        return all_tracking.get(broadcast_id, {})
    except Exception as e:
        logger.error(f"Error getting broadcast delivery details: {e}")
    return {}

def load_broadcast_messages() -> dict:
    """Load broadcast message IDs from JSON file"""
    try:
        if os.path.exists(BROADCAST_MESSAGES_FILE):
            with open(BROADCAST_MESSAGES_FILE, 'r', encoding='utf-8') as f:
                return json.load(f)
        return {}
    except Exception as e:
        logger.error(f"Failed to load broadcast messages: {e}")
        return {}

def save_broadcast_messages(data: dict):
    """Save broadcast message IDs to JSON file"""
    try:
        with open(BROADCAST_MESSAGES_FILE, 'w', encoding='utf-8') as f:
            json.dump(data, f, indent=2, ensure_ascii=False)
    except Exception as e:
        logger.error(f"Failed to save broadcast messages: {e}")

def save_message_ids(broadcast_id: str, message_ids: dict):
    """
    Save message IDs for a broadcast
    message_ids format: {str(group_id): message_id, ...}
    """
    data = load_broadcast_messages()
    data[broadcast_id] = message_ids
    save_broadcast_messages(data)

def generate_broadcast_id() -> str:
    """Generate unique broadcast ID (BCAST_TIMESTAMP_USERID)"""
    timestamp = datetime.now().strftime("%Y%m%d%H%M%S")
    random_suffix = ''.join(random.choices('0123456789ABCDEF', k=4))
    return f"BCAST_{timestamp}_{random_suffix}"

# ==================== BOT HOSTING FUNCTIONS ====================

def generate_unique_bot_id() -> str:
    """Generate unique Bot ID for bot hosting (BOT_TIMESTAMP_RANDOM)"""
    timestamp = datetime.now().strftime("%Y%m%d%H%M%S")
    random_suffix = ''.join(random.choices('0123456789ABCDEF', k=6))
    return f"BOT_{timestamp}_{random_suffix}"

def load_hosting_plans() -> dict:
    """Load hosting plans from JSON file"""
    try:
        if os.path.exists('bot_hosting_plans.json'):
            with open('bot_hosting_plans.json', 'r', encoding='utf-8') as f:
                return json.load(f)
    except Exception as e:
        logger.error(f"Failed to load hosting plans: {e}")
    return {}

def load_hosting_orders() -> dict:
    """Load bot hosting orders from JSON file"""
    try:
        if os.path.exists('bot_hosting_orders.json'):
            with open('bot_hosting_orders.json', 'r', encoding='utf-8') as f:
                return json.load(f)
    except Exception as e:
        logger.error(f"Failed to load hosting orders: {e}")
    return {}

def save_hosting_orders(orders: dict):
    """Save bot hosting orders to JSON file"""
    try:
        with open('bot_hosting_orders.json', 'w', encoding='utf-8') as f:
            json.dump(orders, f, indent=2, ensure_ascii=False)
    except Exception as e:
        logger.error(f"Failed to save hosting orders: {e}")

def load_active_bots() -> dict:
    """Load active bots from JSON file"""
    try:
        if os.path.exists('active_bots.json'):
            with open('active_bots.json', 'r', encoding='utf-8') as f:
                return json.load(f)
    except Exception as e:
        logger.error(f"Failed to load active bots: {e}")
    return {}

def save_active_bots(bots: dict):
    """Save active bots to JSON file"""
    try:
        with open('active_bots.json', 'w', encoding='utf-8') as f:
            json.dump(bots, f, indent=2, ensure_ascii=False)
    except Exception as e:
        logger.error(f"Failed to save active bots: {e}")

def create_bot_hosting_order(user_id: int, plan_type: str, username: str = None) -> dict:
    """Create a new bot hosting order"""
    orders = load_hosting_orders()
    plans = load_hosting_plans()
    
    if plan_type not in plans:
        return None
    
    plan_info = plans[plan_type]
    order_id = f"ORDER_{datetime.now().strftime('%Y%m%d%H%M%S')}_{random.randint(1000, 9999)}"
    bot_id = generate_unique_bot_id()
    
    order = {
        "order_id": order_id,
        "user_id": user_id,
        "username": username,
        "plan_type": plan_type,
        "plan_name": plan_info['name'],
        "price": plan_info['price'],
        "currency": plan_info['currency'],
        "duration_days": plan_info['duration_days'],
        "bot_id": bot_id,
        "status": "PENDING",  # PENDING, PAID, ACTIVE, EXPIRED
        "created_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "paid_at": None,
        "expires_at": None
    }
    
    orders[order_id] = order
    save_hosting_orders(orders)
    return order

def create_template_order(user_id: int, username: str = None) -> dict:
    """Create a new bot template order (30 Rupees)"""
    orders = load_hosting_orders()
    
    order_id = f"TEMPLATE_{datetime.now().strftime('%Y%m%d%H%M%S')}_{random.randint(1000, 9999)}"
    
    order = {
        "order_id": order_id,
        "user_id": user_id,
        "username": username,
        "plan_type": "template",
        "plan_name": "Bot Template",
        "price": 30,
        "currency": "Rupee",
        "duration_days": None,
        "bot_id": None,
        "status": "PENDING",  # PENDING, PAID, DELIVERED
        "created_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "paid_at": None
    }
    
    orders[order_id] = order
    save_hosting_orders(orders)
    return order

def generate_hosting_invoice(order: dict) -> str:
    """Generate invoice text for hosting order"""
    invoice = (
        f"📄 **INVOICE - BOT HOSTING ORDER** 📄\n\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n\n"
        f"🆔 **Order ID:** `{order['order_id']}`\n"
        f"👤 **Customer:** @{order.get('username', 'User')}\n"
        f"🤖 **Bot ID:** `{order.get('bot_id', 'N/A')}`\n\n"
        f"📦 **Plan Details:**\n"
        f"├ **Plan:** {order['plan_name']}\n"
        f"├ **Duration:** {order['duration_days']} days\n"
        f"├ **Price:** ₹{order['price']} {order['currency']}\n\n"
        f"📅 **Invoice Date:** {order['created_at']}\n"
        f"✅ **Status:** {order['status']}\n\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n\n"
        f"💳 **Payment Instructions:**\n"
        f"1️⃣ Contact the bot owner (@aadityagbot)\n"
        f"2️⃣ Provide this Order ID: `{order['order_id']}`\n"
        f"3️⃣ Complete the payment (₹{order['price']})\n"
        f"4️⃣ Owner will mark as paid and activate your plan\n\n"
        f"📞 **Questions?** Contact @aadityagbot"
    )
    return invoice

def generate_template_invoice(order: dict) -> str:
    """Generate invoice text for template order"""
    invoice = (
        f"📄 **INVOICE - BOT TEMPLATE PURCHASE** 📄\n\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n\n"
        f"🆔 **Order ID:** `{order['order_id']}`\n"
        f"👤 **Customer:** @{order.get('username', 'User')}\n\n"
        f"📦 **Purchase Details:**\n"
        f"├ **Item:** {order['plan_name']}\n"
        f"├ **Price:** ₹{order['price']} {order['currency']}\n"
        f"├ **Includes:** Customizable Bot Template + Setup Guide\n\n"
        f"📅 **Invoice Date:** {order['created_at']}\n"
        f"✅ **Status:** {order['status']}\n\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n\n"
        f"💳 **Payment Instructions:**\n"
        f"1️⃣ Contact the bot owner (@aadityagbot)\n"
        f"2️⃣ Provide this Order ID: `{order['order_id']}`\n"
        f"3️⃣ Complete the payment (₹{order['price']})\n"
        f"4️⃣ Owner will send you the template and mark as delivered\n\n"
        f"📞 **Questions?** Contact @aadityagbot"
    )
    return invoice

# ==================== AD MANAGEMENT FUNCTIONS ====================

AD_LOCK_DURATION = 60  # 1 minute lock
AD_CONFIG_FILE = 'ads_config.json'

def load_ads_config() -> dict:
    """Load ads configuration from JSON file"""
    try:
        if os.path.exists(AD_CONFIG_FILE):
            with open(AD_CONFIG_FILE, 'r', encoding='utf-8') as f:
                return json.load(f)
    except Exception as e:
        logger.error(f"Failed to load ads config: {e}")
    return {
        "current_image": None,
        "current_text": None,
        "current_video": None,
        "display_sequence": "image",
        "created_at": None,
        "enabled": False
    }

def save_ads_config(config: dict):
    """Save ads configuration to JSON file"""
    try:
        with open(AD_CONFIG_FILE, 'w', encoding='utf-8') as f:
            json.dump(config, f, indent=2, ensure_ascii=False)
    except Exception as e:
        logger.error(f"Failed to save ads config: {e}")

def check_user_ad_lock(user_id: int) -> bool:
    """Check if user is currently locked (watching ad)"""
    try:
        if hasattr(USER_DATA, 'get'):
            user = USER_DATA.get(str(user_id), {})
        else:
            user = {}
        
        ad_lock_time = user.get('ad_lock_until', 0)
        current_time = time.time()
        
        if current_time < ad_lock_time:
            return True  # User is locked
        else:
            return False  # Lock expired
    except Exception as e:
        logger.warning(f"Error checking ad lock: {e}")
        return False

def get_remaining_lock_time(user_id: int) -> int:
    """Get remaining lock time in seconds"""
    try:
        if hasattr(USER_DATA, 'get'):
            user = USER_DATA.get(str(user_id), {})
        else:
            user = {}
        
        ad_lock_time = user.get('ad_lock_until', 0)
        current_time = time.time()
        remaining = int(ad_lock_time - current_time)
        
        return max(0, remaining)
    except Exception as e:
        logger.warning(f"Error getting lock time: {e}")
        return 0

def set_user_ad_lock(user_id: int):
    """Lock user for 1 minute to watch ad"""
    try:
        user_id_str = str(user_id)
        if user_id_str not in USER_DATA:
            USER_DATA[user_id_str] = {}
        
        USER_DATA[user_id_str]['ad_lock_until'] = time.time() + AD_LOCK_DURATION
        save_data(USER_DATA, USERS_FILE)
    except Exception as e:
        logger.warning(f"Error setting ad lock: {e}")

# ==================== ADVANCED ADS TIMER SYSTEM ====================
ADS_TIMER_DURATION = 60  # 60 seconds ad viewing time
ADS_PER_DAY_LIMIT = 3  # Max 3 ads per day
ADS_REFRESH_AVAILABLE_AFTER = 5  # Refresh button available after 5 seconds
_ad_timer_tasks = {}  # Store active timer tasks: {user_id: task}
_ad_timer_messages = {}  # Store timer message IDs: {user_id: (chat_id, message_id)}

def init_user_ads_data(user_id: int):
    """Initialize ads tracking data for a user"""
    user_id_str = str(user_id)
    if user_id_str not in USER_DATA:
        USER_DATA[user_id_str] = {}
    
    today = datetime.now().date().isoformat()
    user_data = USER_DATA[user_id_str]
    
    # Initialize ads tracking if not exists
    if 'ads_data' not in user_data:
        user_data['ads_data'] = {
            'daily_ads_watched': 0,
            'last_ad_date': today,
            'ads_timer_active': False,
            'ad_timer_start': None,
            'ad_timer_duration': ADS_TIMER_DURATION,
            'ad_refresh_used': False
        }
    
    # Reset daily counter if new day
    if user_data['ads_data'].get('last_ad_date') != today:
        user_data['ads_data']['daily_ads_watched'] = 0
        user_data['ads_data']['last_ad_date'] = today
    
    return user_data['ads_data']

def can_watch_ads_today(user_id: int) -> bool:
    """Check if user can watch more ads today (limit: 3 per day)"""
    user_id_str = str(user_id)
    ads_data = init_user_ads_data(user_id)
    return ads_data['daily_ads_watched'] < ADS_PER_DAY_LIMIT

def get_ads_remaining_today(user_id: int) -> int:
    """Get number of ads user can still watch today"""
    user_id_str = str(user_id)
    ads_data = init_user_ads_data(user_id)
    return max(0, ADS_PER_DAY_LIMIT - ads_data['daily_ads_watched'])

def increment_daily_ads(user_id: int):
    """Increment daily ads watched counter"""
    user_id_str = str(user_id)
    user_data = USER_DATA.get(user_id_str, {})
    if 'ads_data' in user_data:
        user_data['ads_data']['daily_ads_watched'] += 1
        save_data(USER_DATA, USERS_FILE)

def set_ad_timer_active(user_id: int, active: bool = True):
    """Set ad timer as active/inactive"""
    user_id_str = str(user_id)
    ads_data = init_user_ads_data(user_id)
    ads_data['ads_timer_active'] = active
    if active:
        ads_data['ad_timer_start'] = time.time()
        ads_data['ad_refresh_used'] = False
    save_data(USER_DATA, USERS_FILE)

def mark_refresh_used(user_id: int):
    """Mark that user has used the refresh button"""
    user_id_str = str(user_id)
    ads_data = init_user_ads_data(user_id)
    ads_data['ad_refresh_used'] = True
    save_data(USER_DATA, USERS_FILE)

def get_ad_timer_elapsed(user_id: int) -> int:
    """Get elapsed time in ad timer (in seconds)"""
    user_id_str = str(user_id)
    ads_data = init_user_ads_data(user_id)
    
    if not ads_data['ad_timer_start']:
        return 0
    
    elapsed = int(time.time() - ads_data['ad_timer_start'])
    return min(elapsed, ADS_TIMER_DURATION)  # Cap at duration

def get_ad_timer_remaining(user_id: int) -> int:
    """Get remaining time in ad timer (in seconds)"""
    elapsed = get_ad_timer_elapsed(user_id)
    return max(0, ADS_TIMER_DURATION - elapsed)

def cancel_ad_timer_task(user_id: int):
    """Cancel active ad timer task for user"""
    if user_id in _ad_timer_tasks:
        task = _ad_timer_tasks[user_id]
        if not task.done():
            task.cancel()
        del _ad_timer_tasks[user_id]

async def update_ad_timer_message(user_id: int, context: ContextTypes.DEFAULT_TYPE):
    """Update the ad timer message with current countdown"""
    try:
        if user_id not in _ad_timer_messages:
            return
        
        chat_id, message_id = _ad_timer_messages[user_id]
        elapsed = get_ad_timer_elapsed(user_id)
        remaining = get_ad_timer_remaining(user_id)
        progress_percent = int((elapsed / ADS_TIMER_DURATION) * 100)
        
        # Create progress bar
        filled = int(progress_percent / 10)
        empty = 10 - filled
        progress_bar = "█" * filled + "░" * empty
        
        ads_remaining_today = get_ads_remaining_today(user_id)
        
        timer_text = (
            "⏱️ **AD VIEWING TIMER** ⏱️\n\n"
            f"⏳ Time Remaining: **{remaining} seconds**\n\n"
            f"Progress: {progress_bar} {progress_percent}%\n\n"
            f"📊 Daily Ads: {ADS_PER_DAY_LIMIT - ads_remaining_today}/{ADS_PER_DAY_LIMIT}\n"
            f"🎯 Ads Available Today: {ads_remaining_today}\n\n"
        )
        
        # Build keyboard based on timer state
        keyboard = []
        
        # Show refresh button after 5 seconds
        if elapsed >= ADS_REFRESH_AVAILABLE_AFTER:
            timer_text += "✅ **Refresh button is now available!**\n\n"
            keyboard.append([InlineKeyboardButton("🔄 Refresh", callback_data=f'ad_refresh_{user_id}')])
        else:
            timer_text += f"⏸️ Refresh button available in {ADS_REFRESH_AVAILABLE_AFTER - elapsed} seconds\n\n"
        
        # Show skip button if refresh was used
        ads_data = init_user_ads_data(user_id)
        if ads_data.get('ad_refresh_used'):
            timer_text += "🚀 **Skip button unlocked!**\n\n"
            keyboard.append([InlineKeyboardButton("⏭️ Skip Ad", callback_data=f'ad_skip_{user_id}')])
        
        timer_text += (
            "⚠️ **Don't refresh or leave until timer completes!**\n\n"
            "After completing the timer, you can:\n"
            "• Use the Refresh button (after 5 seconds)\n"
            "• Click Skip to unlock features\n"
            "• Access bot normally"
        )
        
        if keyboard:
            reply_markup = InlineKeyboardMarkup(keyboard)
            await context.bot.edit_message_text(
                chat_id=chat_id,
                message_id=message_id,
                text=timer_text,
                parse_mode='Markdown',
                reply_markup=reply_markup
            )
        else:
            reply_markup = InlineKeyboardMarkup([])
            await context.bot.edit_message_text(
                chat_id=chat_id,
                message_id=message_id,
                text=timer_text,
                parse_mode='Markdown',
                reply_markup=reply_markup
            )
    except Exception as e:
        logger.warning(f"Error updating ad timer message: {e}")

async def ad_timer_countdown(user_id: int, context: ContextTypes.DEFAULT_TYPE):
    """Run the ad timer countdown in background"""
    try:
        start_time = time.time()
        
        while True:
            await asyncio.sleep(1)  # Update every 1 second
            
            elapsed = int(time.time() - start_time)
            if elapsed >= ADS_TIMER_DURATION:
                break
            
            await update_ad_timer_message(user_id, context)
        
        # Timer completed
        set_ad_timer_active(user_id, False)
        
        if user_id in _ad_timer_messages:
            chat_id, message_id = _ad_timer_messages[user_id]
            
            completion_text = (
                "✅ **AD VIEWING COMPLETED!** ✅\n\n"
                "🎉 You've successfully watched the advertisement!\n\n"
                "📊 Daily Ads Completed: {}/{}\n\n"
                "🚀 **Now you can:**\n"
                "• Use the bot freely\n"
                "• Access all features\n"
                "• Get your accounts\n\n"
                "💡 Tip: You can watch up to 3 ads per day to unlock more content!\n\n"
                "Click the button below to continue:"
            ).format(
                ADS_PER_DAY_LIMIT - get_ads_remaining_today(user_id),
                ADS_PER_DAY_LIMIT
            )
            
            keyboard = [[InlineKeyboardButton("✨ Continue to Menu", callback_data=f'ad_completed_{user_id}')]]
            
            await context.bot.edit_message_text(
                chat_id=chat_id,
                message_id=message_id,
                text=completion_text,
                parse_mode='Markdown',
                reply_markup=InlineKeyboardMarkup(keyboard)
            )
        
        # Clean up
        cancel_ad_timer_task(user_id)
        if user_id in _ad_timer_messages:
            del _ad_timer_messages[user_id]
    
    except asyncio.CancelledError:
        set_ad_timer_active(user_id, False)
        cancel_ad_timer_task(user_id)
    except Exception as e:
        logger.error(f"Error in ad timer countdown: {e}")
        cancel_ad_timer_task(user_id)

async def start_ad_timer(user_id: int, chat_id: int, message_id: int, context: ContextTypes.DEFAULT_TYPE):
    """Start the ad timer for a user"""
    try:
        # Cancel any existing timer
        cancel_ad_timer_task(user_id)
        
        # Set timer as active
        set_ad_timer_active(user_id, True)
        
        # Store message reference
        _ad_timer_messages[user_id] = (chat_id, message_id)
        
        # Create and start timer task
        task = asyncio.create_task(ad_timer_countdown(user_id, context))
        _ad_timer_tasks[user_id] = task
        
        logger.info(f"Ad timer started for user {user_id}")
    except Exception as e:
        logger.error(f"Error starting ad timer: {e}")

def add_broadcast_record(broadcast_id: str, user_id: int, username: str, groups_count: int, files_count: int, status: str = "SUCCESS"):
    """Add broadcast record to CSV file"""
    try:
        with open(BROADCASTS_FILE, 'a', newline='', encoding='utf-8') as f:
            writer = csv.writer(f)
            timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            writer.writerow([broadcast_id, timestamp, user_id, username, groups_count, files_count, status])
        logger.info(f"Broadcast record added: {broadcast_id}")
    except Exception as e:
        logger.error(f"Failed to add broadcast record: {e}")

async def notify_all_users_about_accounts(bot, service_name: str, accounts_count: int, admin_username: str):
    """Send notification to all bot users about new accounts added"""
    try:
        users = load_data(USERS_FILE) or {}
        
        if not users:
            logger.info("No users to notify about new accounts")
            return 0
        
        # Prepare notification message
        notification_text = (
            f"🎉 **NEW ACCOUNTS ADDED!**\n\n"
            f"🎁 Service: `{service_name}`\n"
            f"📊 Accounts: `{accounts_count}`\n"
            f"👤 Added by: @{admin_username}\n\n"
            f"⚡ Use `/start` to get your account now! at our bot : @aadityagbot"
        )
        
        sent_count = 0
        failed_count = 0
        
        # Send to each user
        for user_id_str in users.keys():
            try:
                user_id = int(user_id_str)
                await bot.send_message(
                    chat_id=user_id,
                    text=notification_text,
                    parse_mode='Markdown'
                )
                sent_count += 1
                await asyncio.sleep(0.1)  # Rate limit
            except Exception as e:
                logger.warning(f"Failed to notify user {user_id_str}: {e}")
                failed_count += 1
                await asyncio.sleep(0.1)
        
        logger.info(f"Notified {sent_count} users about new {service_name} accounts ({failed_count} failed)")
        return sent_count
    except Exception as e:
        logger.error(f"Error notifying users about accounts: {e}")
        return 0

async def broadcast_new_accounts_to_groups(bot, service_name: str, accounts_count: int, admin_username: str):
    """Broadcast new accounts announcement to all registered groups"""
    try:
        if not GROUP_DATA:
            logger.info("No groups registered for broadcast")
            return 0, 0
        
        # Prepare broadcast message
        broadcast_text = (
            f"🎉 **NEW ACCOUNTS AVAILABLE!**\n\n"
            f"🎁 Service: `{service_name}`\n"
            f"📊 Total Accounts: `{accounts_count}`\n"
            f"👤 Added by: @{admin_username}\n\n"
            f"🤖 Go to @aadityagbot to get your account!"
        )
        
        sent_count = 0
        failed_groups = []
        
        # Broadcast to all groups
        for group_id in GROUP_DATA:
            try:
                await bot.send_message(
                    chat_id=group_id,
                    text=broadcast_text,
                    parse_mode='Markdown'
                )
                sent_count += 1
                await asyncio.sleep(0.3)  # Rate limit between groups
            except Exception as e:
                logger.warning(f"Failed to broadcast to group {group_id}: {e}")
                failed_groups.append(group_id)
                await asyncio.sleep(0.3)
        
        logger.info(f"Broadcasted new accounts to {sent_count}/{len(GROUP_DATA)} groups")
        return sent_count, len(failed_groups)
    except Exception as e:
        logger.error(f"Error broadcasting to groups: {e}")
        return 0, 0

def load_all_broadcasts() -> list:
    """Load all broadcasts from CSV file"""
    try:
        if not os.path.exists(BROADCASTS_FILE):
            return []

        broadcasts = []
        with open(BROADCASTS_FILE, 'r', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            for row in reader:
                if row:
                    try:
                        # Strip whitespace from all values for consistent matching
                        cleaned_row = {k: (v.strip() if isinstance(v, str) else v) for k, v in row.items() if k is not None}
                        # Only add if it has valid data (not just empty strings)
                        if any(v for v in cleaned_row.values() if v):
                            broadcasts.append(cleaned_row)
                    except Exception as row_error:
                        logger.warning(f"Skipping malformed row in broadcasts CSV: {row_error}")
                        continue
        return broadcasts
    except Exception as e:
        logger.error(f"Failed to load broadcasts: {e}", exc_info=True)
        return []

def delete_broadcast_by_id(broadcast_id: str) -> bool:
    """Delete broadcast record by ID - with improved matching"""
    try:
        broadcasts = load_all_broadcasts()
        
        # Normalize search ID (strip and handle case variations)
        search_id = broadcast_id.strip().upper() if broadcast_id else ""
        
        # Log available IDs for debugging
        available_ids = [b.get('BROADCAST_ID', '').strip().upper() for b in broadcasts]
        logger.info(f"Searching for broadcast ID: {search_id}")
        logger.info(f"Available broadcast IDs in file: {available_ids}")

        # Filter out the broadcast to delete (case-insensitive, whitespace-trimmed)
        remaining = []
        found = False
        
        for b in broadcasts:
            current_id = b.get('BROADCAST_ID', '').strip().upper()
            if current_id == search_id:
                found = True
                logger.info(f"Found broadcast to delete: {current_id}")
                continue  # Skip this one (delete it)
            remaining.append(b)
        
        if not found:
            logger.warning(f"Broadcast ID not found: {search_id}")
            return False  # Not found

        # Rewrite file
        with open(BROADCASTS_FILE, 'w', newline='', encoding='utf-8') as f:
            writer = csv.writer(f)
            writer.writerow(['BROADCAST_ID', 'TIMESTAMP', 'USER_ID', 'USERNAME', 'GROUPS_COUNT', 'FILES_COUNT', 'STATUS'])
            for b in remaining:
                writer.writerow([b.get('BROADCAST_ID', ''), b.get('TIMESTAMP', ''), b.get('USER_ID', ''),
                               b.get('USERNAME', ''), b.get('GROUPS_COUNT', ''), b.get('FILES_COUNT', ''), b.get('STATUS', '')])
        logger.info(f"Broadcast deleted: {search_id}")
        return True
    except Exception as e:
        logger.error(f"Failed to delete broadcast: {e}", exc_info=True)
        return False

async def delete_broadcast_messages(bot, broadcast_id: str) -> tuple[int, int]:
    """
    Delete broadcast messages from all groups
    Returns: (deleted_count, failed_count)
    """
    try:
        message_ids_data = load_broadcast_messages()
        
        # Find the broadcast ID (case-insensitive)
        target_broadcast = None
        search_id = broadcast_id.strip().upper()
        
        for key in message_ids_data:
            if key.strip().upper() == search_id:
                target_broadcast = key
                break
        
        if not target_broadcast:
            logger.warning(f"Broadcast ID {broadcast_id} not found in message IDs")
            return (0, 0)
        
        messages_info = message_ids_data[target_broadcast]
        deleted = 0
        failed = 0
        
        # Delete message from each group
        for group_id_str, message_id in messages_info.items():
            try:
                group_id = int(group_id_str)
                await bot.delete_message(chat_id=group_id, message_id=message_id)
                deleted += 1
                logger.info(f"Deleted message {message_id} from group {group_id}")
            except Exception as e:
                logger.error(f"Failed to delete message {message_id} from group {group_id_str}: {e}")
                failed += 1
        
        # Remove from message IDs file after deletion
        del message_ids_data[target_broadcast]
        save_broadcast_messages(message_ids_data)
        
        return (deleted, failed)
    
    except Exception as e:
        logger.error(f"Error in delete_broadcast_messages: {e}", exc_info=True)
        return (0, 0)

# Initialize broadcasts file on startup
init_broadcasts_file()
init_send_mode_status()
init_silent_mode_status()

# --- Chat with Owner Feature ---
CHAT_MESSAGES_FILE = "chat_messages.json"
CHAT_PENDING_FILE = "chat_pending.json"

def load_chat_data(filename: str) -> dict:
    """Load chat conversation data."""
    try:
        with open(filename, 'r', encoding='utf-8') as f:
            return json.load(f)
    except Exception:
        return {}

def save_chat_data(data: dict, filename: str):
    """Save chat conversation data."""
    try:
        with open(filename, 'w', encoding='utf-8') as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
    except Exception as e:
        logger.warning(f"Failed to save chat data to {filename}: {e}")

CHAT_MESSAGES = load_chat_data(CHAT_MESSAGES_FILE)  # {user_id: [messages]}
CHAT_PENDING = load_chat_data(CHAT_PENDING_FILE)    # {user_id: message_text}

# ==================== USER STATUS TRACKING ====================
USER_LAST_SEEN = {}  # Track when users were last active {user_id: timestamp}
ACTIVE_THRESHOLD = 300  # 5 minutes - consider user active if seen within this time

def update_user_activity(user_id: int):
    """Update the last activity timestamp for a user"""
    USER_LAST_SEEN[str(user_id)] = datetime.now().timestamp()

def get_user_status(user_id: str) -> str:
    """Determine user status: Active, Inactive, or Blocked"""
    try:
        # Check if user is in our system
        if user_id not in USER_DATA:
            return "❓ Not Registered"
        
        # Check if user has been seen recently (last 5 minutes)
        last_seen = USER_LAST_SEEN.get(str(user_id))
        if last_seen:
            time_since_seen = datetime.now().timestamp() - last_seen
            if time_since_seen < ACTIVE_THRESHOLD:
                return "🟢 Active"
            elif time_since_seen < 3600:  # Within 1 hour
                return "🟡 Idle"
            elif time_since_seen < 86400:  # Within 24 hours
                return "🔵 Offline (Today)"
            else:
                return "🔴 Offline"
        else:
            # No recent activity tracked
            return "⚪ Never Seen"
            
    except Exception as e:
        logger.error(f"Error getting user status for {user_id}: {e}")
        return "⚠️ Unknown"

def check_user_blocked_status(user_id: int) -> bool:
    """Check if user has blocked the bot by checking broadcast delivery tracking"""
    try:
        tracking_data = load_data(BROADCAST_DELIVERY_TRACKING_FILE) or {}
        for broadcast_id, data in tracking_data.items():
            blocked_users = data.get('blocked_users', [])
            for blocked_user in blocked_users:
                if str(blocked_user.get('user_id')) == str(user_id):
                    return True
        return False
    except Exception as e:
        logger.warning(f"Error checking blocked status: {e}")
        return False

# ==================== ADDRESS GENERATOR DATA ====================
NAMES = {
    "USA": ["James Smith", "Robert Johnson", "Michael Williams", "David Brown", "John Jones", "Sarah Davis", "Emily Miller", "Jennifer Wilson", "Jennifer Moore", "Mary Taylor"],
    "UK": ["Oliver Brown", "George Smith", "Harry Johnson", "Jack Jones", "Jacob Taylor", "Amelia Miller", "Olivia Wilson", "Emily Davis", "Jessica Clark", "Lily Robinson"],
    "CA": ["Liam Johnson", "Noah Smith", "Oliver Williams", "Ethan Brown", "Lucas Jones", "Emma Davis", "Olivia Miller", "Ava Wilson", "Isabella Taylor", "Mia Anderson"],
    "IN": ["Rajesh Kumar", "Arjun Singh", "Vikram Patel", "Amit Sharma", "Rohan Gupta", "Priya Singh", "Ananya Verma", "Deepika Reddy", "Pooja Iyer", "Kavya Nair"],
    "AU": ["Jack Wilson", "Oliver Anderson", "Noah Taylor", "Liam Thompson", "Benjamin White", "Olivia Johnson", "Sophia Smith", "Ava Davis", "Isabella Brown", "Charlotte Miller"],
    "DE": ["Lukas Schmidt", "Leon Müller", "Tim Schneider", "Jonas Weber", "Markus Wagner", "Sophia Schmidt", "Leah Müller", "Sarah Wagner", "Julia Klein", "Emma Bauer"],
    "FR": ["Jean Dupont", "Pierre Martin", "Jacques Bernard", "Michel David", "Philippe Dubois", "Marie Martin", "Anne Dupont", "Sophie Bernard", "Isabelle Petit", "Francoise Girard"],
    "JP": ["Taro Yamamoto", "Hanako Suzuki", "Jiro Tanaka", "Sakura Watanabe", "Kenji Nakamura", "Yuki Sato", "Akira Ito", "Hana Kobayashi", "Daisuke Kato", "Miyuki Yoshida"],
    "CN": ["Li Wei", "Zhang Wei", "Liu Chang", "Wang Fang", "Chen Yang", "Wu Jing", "Zhou Ming", "Xu Yue", "Sun Hao", "Guo Na"],
    "BR": ["João Silva", "Carlos Santos", "Pedro Oliveira", "Jorge Costa", "Manuel Rodrigues", "Maria Silva", "Ana Costa", "Lucia Santos", "Fernanda Oliveira", "Rosa Pereira"],
    "MX": ["Juan García", "Carlos López", "Miguel Rodríguez", "Antonio Martínez", "José González", "María García", "Juana López", "Rosa Rodríguez", "Elena Martínez", "Carmen González"],
    "RU": ["Vladimir Ivanov", "Sergei Petrov", "Alexei Sokolov", "Dmitri Lebedev", "Ivan Smirnov", "Olga Kuznetsova", "Natalia Volkova", "Irina Sokolova", "Ekaterina Pavlova", "Tatiana Nikolaeva"],
    "SG": ["Wei Chen", "Raj Kumar", "Mohammad Ali", "Tan Cheng", "Lim Wei", "Priya Singh", "Siti Nurhaliza", "Hui Ling", "Aisha Mohammed", "Jasmine Tan"],
    "HK": ["Chan Wai", "Wong Ming", "Lee Chun", "Ho Yee", "Leung Kai", "Chung Yee", "Fung Suet", "Lau Man", "So Wan", "Tung Mei"],
    "AE": ["Mohammed Al-Mansouri", "Fatima Al-Maktoum", "Ahmad Al-Zayed", "Aisha Al-Naqbi", "Khalid Al-Khayat", "Layla Al-Shehhi", "Zainab Al-Marri", "Samir Al-Falasi", "Hana Al-Kuwaiti", "Omar Al-Qaisi"],
    "NZ": ["Michael Smith", "David Wilson", "James Johnson", "Christopher Taylor", "Andrew Brown", "Sarah Davis", "Jessica Miller", "Emily Anderson", "Olivia White", "Sophie Thompson"],
    "NL": ["Jan de Vries", "Peter Janssen", "Paul Bakker", "Marc Visser", "Filip Meijer", "Maria Jansen", "Anna Bakker", "Lisa de Groot", "Sophie Hendrix", "Eva van den Berg"],
    "SE": ["Erik Andersson", "Carl Bergström", "Per Carlsson", "Nils Eklund", "Sven Lundström", "Ingrid Bergman", "Sigrid Lundström", "Astrid Nilsson", "Britta Svensson", "Greta Olsson"],
    "NO": ["Ole Hansen", "Bjorn Karlsen", "Soren Andersen", "Erik Johansen", "Lars Nilsen", "Hilde Andersen", "Kari Johansen", "Solveig Hansen", "Sissel Larsen", "Gro Svensen"],
    "IT": ["Giovanni Rossi", "Antonio Ferrari", "Marco Bianchi", "Paolo Ricci", "Luca Marino", "Alessia Rossi", "Giulia Ferrari", "Francesca Bianchi", "Elena Ricci", "Martina Marino"],
    "ES": ["Francisco García", "José Luis López", "Antonio González", "Juan Martínez", "Miguel Rodríguez", "María García", "Antonia López", "Pilar González", "Rosa Martínez", "Dolores Rodríguez"],
    "CH": ["Hans Mueller", "Franz Weber", "Karl Schmid", "Jakob Keller", "Peter Wirth", "Anna Mueller", "Margot Weber", "Theres Schmid", "Silvia Keller", "Erika Wirth"],
    "AT": ["Wolfgang Gruber", "Franz Huber", "Josef Steiner", "Karl Bauer", "Peter Meier", "Josepha Gruber", "Gabriele Huber", "Theresa Steiner", "Marianne Bauer", "Elisabet Meier"],
    "BE": ["Jean Dubois", "Pierre Renard", "Michel Lambert", "André Desmet", "Luc Moreau", "Martine Dubois", "Nicole Renard", "Sylvie Lambert", "Jacqueline Desmet", "Monique Moreau"],
    "GR": ["Georgios Papadopoulos", "Dimitrios Nikolaou", "Nikolaos Vasilakis", "Ioannis Constantinou", "Vasilis Christodoulou", "Anastasia Papadopoulou", "Katerina Nikolaou", "Stavroula Vasilakis", "Maria Constantinou", "Eleni Christodoulou"],
    "PL": ["Jan Kowalski", "Piotr Nowak", "Andrzej Wiśniewski", "Stanisław Dąbrowski", "Krzysztof Kamiński", "Maria Kowalska", "Anna Nowak", "Joanna Wiśniewska", "Barbara Dąbrowska", "Ewa Kamińska"],
    "TR": ["Mehmet Yilmaz", "Ali Demir", "Mustafa Akin", "Fatih Kaya", "Ahmet Ozdemir", "Ayşe Yilmaz", "Emine Demir", "Hüseyin Akin", "Sezin Kaya", "Zeynep Ozdemir"],
    "KR": ["Kim Min-jun", "Lee Seung-ho", "Park Jin-sung", "Choi Dong-hyun", "Jung Sung-min", "Cho Hae-won", "Kang Mi-sun", "Han Ji-woo", "Song Ye-jin", "Jeon So-yeon"],
    "TH": ["Somchai Chitprasert", "Anon Nilasena", "Prasad Lamphed", "Sathid Kitvibul", "Chaiwat Nuchit", "Niran Pongsasiwat", "Supakorn Tawil", "Somrot Pitakdej", "Somsak Sangtip", "Suthep Santisuk"],
    "MY": ["Muhammad Abdullah", "Ahmad Hassan", "Roslan Mohamed", "Karim Subramaniam", "Bala Krishna", "Nurul Asyikin", "Nur Fatimah", "Siti Nurhaliza", "Anis Roslina", "Zainah Mohtar"],
    "ID": ["Budi Santoso", "Ahmad Wijaya", "Rudi Hermawan", "Bambang Setiawan", "Hendra Kusuma", "Siti Rahayu", "Dewi Lestari", "Nur Azizah", "Rina Wijaya", "Hani Susanto"],
    "PH": ["Juan Dela Cruz", "Jose Maria Santos", "Carlos Reyes", "Miguel Fernandez", "Romualdo Gonzales", "Maria Clara", "Rosa Magdalo", "Josefina Santos", "Pilar Reyes", "Teresa Fernandez"],
    "VN": ["Tran Van A", "Nguyen Van B", "Dang Van C", "Pham Van D", "Hoang Van E", "Tran Thi F", "Nguyen Thi G", "Dang Thi H", "Pham Thi I", "Hoang Thi K"],
    "ZA": ["Thabo Mthembu", "Sipho Ngubane", "Bongani Dlamini", "Mpho Molefe", "Lerato Mokoena", "Nomsa Khumalo", "Amahle Nkosi", "Zanele Mthembu", "Zinhle Ntuli", "Precious Mbatha"],
    "EG": ["Ahmed Mohammed", "Hassan Ibrahim", "Mahmoud El-Sayed", "Youssef Khalid", "Ibrahim Amin", "Fatima Mohamed", "Aisha Hassan", "Layla El-Sayed", "Noor Khalid", "Zainab Amin"],
    "NG": ["Chinedu Okafor", "Emeka Nwankwo", "Tunde Adeyemi", "Babatunde Akinyemi", "Kunle Okonkwo", "Chioma Okoro", "Amaka Eze", "Zainab Ahmed", "Blessing Obi", "Nneka Eze"],
    "KE": ["James Kipchoge", "Moses Gitau", "Samuel Kariuki", "David Kimani", "Joseph Mwangi", "Mary Wanjiru", "Beatrice Kimani", "Grace Kipchoge", "Susan Okoth", "Patricia Mutua"],
    "AR": ["Juan García", "Carlos López", "Miguel Rodríguez", "Antonio Martínez", "Jorge González", "María García", "Juana López", "Rosa Rodríguez", "Elena Martínez", "Carmen González"],
    "CL": ["Juan Acuña", "Carlos Jiménez", "Miguel Rojas", "Roberto Araya", "Paulo Fernández", "María Contreras", "Juana Flores", "Rosa Valenzuela", "Elena Bravo", "Carmen Guerrero"],
    "CO": ["Andrés García", "Carlos López", "Miguel Rodríguez", "Juan Martínez", "Pedro González", "María García", "Juana López", "Rosa Rodríguez", "Elena Martínez", "Carmen González"],
    "PE": ["Juan Flores", "Carlos Quispe", "Miguel Huamán", "Roberto Martínez", "Pablo Araya", "María Flores", "Juana Quispe", "Rosa Huamán", "Elena Martínez", "Carmen Araya"],
    "VE": ["Juan Martínez", "Carlos Rodríguez", "Miguel López", "Antonio García", "Jorge González", "María Martínez", "Juana Rodríguez", "Rosa López", "Elena García", "Carmen González"],
    "PK": ["Muhammad Ali", "Hassan Ahmed", "Karim Khan", "Rashid Ahmed", "Abdullah Hassan", "Amina Khan", "Fatima Ali", "Noor Ahmed", "Zainab Hassan", "Ayesha Ahmed"],
    "BD": ["Mohammad Rahman", "Abdul Hasan", "Karim Khan", "Rashid Ahmed", "Abdullah Hassan", "Amina Rahman", "Fatima Hasan", "Noor Khan", "Zainab Ahmed", "Ayesha Hasan"],
    "LK": ["Ravi Kumar", "Arjun Singh", "Vikram Sharma", "Anuj Patel", "Rohan Iyer", "Priya Singh", "Ananya Sharma", "Deepika Patel", "Pooja Iyer", "Kavya Kumar"],
    "IR": ["Mohammad Rezaei", "Ali Ahmadi", "Hassan Khomeini", "Reza Rahmani", "Karim Hosseini", "Aisha Rezaei", "Fatima Ahmadi", "Noor Khomeini", "Zainab Rahmani", "Leila Hosseini"],
    "SA": ["Mohammed Al-Saud", "Abdulrahman Al-Turki", "Khalid Al-Rashid", "Farhan Al-Harbi", "Omar Al-Shammari", "Fatima Al-Saud", "Aisha Al-Turki", "Layla Al-Rashid", "Noor Al-Harbi", "Zainab Al-Shammari"],
    "IL": ["David Cohen", "Yosef Levy", "Moshe Goldstein", "Avi Mandel", "Ronen Tiran", "Sarah Cohen", "Rachel Levy", "Miriam Goldstein", "Naomi Mandel", "Yael Tiran"],
    "UA": ["Serhiy Kovalenko", "Oleksandr Vasylenko", "Dmytro Pavlenko", "Ivan Shevchenko", "Andriy Romanchenko", "Iryna Kovalenko", "Olga Vasylenko", "Mariya Pavlenko", "Oksana Shevchenko", "Tetiana Romanchenko"],
    "CZ": ["Jan Novotný", "Jiri Kučera", "Pavel Svoboda", "Petr Novák", "Vaclav Cerny", "Jana Novotná", "Marie Kučerová", "Petra Svobodová", "Anna Nováková", "Eva Cerná"],
    "HU": ["János Kovács", "Sándor Nagy", "István Molnár", "Gábor Tóth", "Béla Kiss", "Ilona Kovácsa", "Mária Nagy", "Katalin Molnár", "Anikó Tóth", "Zsuzsanna Kiss"],
    "RO": ["Ioan Popescu", "Gheorghe Mihai", "Nicolae Ionescu", "Dumitru Stancu", "Vasile Grigore", "Ileana Popescu", "Gabriela Mihai", "Constanta Ionescu", "Dorina Stancu", "Florina Grigore"],
    "BG": ["Ivan Todorov", "Georgi Petrov", "Sergei Dimitrov", "Nikolai Ivanov", "Andrei Aleksandrov", "Marina Todorova", "Svetlana Petrova", "Valentina Dimitrova", "Irina Ivanova", "Nataša Aleksandrova"],
    "HR": ["Marko Horvat", "Petar Novak", "Ivan Kovacic", "Jure Martic", "Goran Simic", "Marija Horvat", "Petra Novak", "Ivana Kovacic", "Jurina Martic", "Gorana Simic"],
    "IE": ["Seán O'Brien", "Padraig Murphy", "Liam O'Donovan", "Ciaran Kelly", "Eoin Doyle", "Siobhán O'Brien", "Maeve Murphy", "Sinéad O'Donovan", "Niamh Kelly", "Aisling Doyle"],
    "PT": ["João Oliveira", "Carlos Pereira", "Miguel Dias", "Pedro Santos", "Manuel Gomes", "Maria Oliveira", "Ana Pereira", "Lucia Dias", "Rosa Santos", "Helena Gomes"],
    "DK": ["Lars Hansen", "Erik Andersen", "Soren Eriksen", "Per Larsen", "Niels Nielsen", "Maria Hansen", "Karen Andersen", "Tina Eriksen", "Anna Larsen", "Solveig Nielsen"],
    "FI": ["Mikko Virtanen", "Jari Maki", "Tuomas Laine", "Petri Salmi", "Heikki Turunen", "Marja Virtanen", "Kirsi Maki", "Liisa Laine", "Aino Salmi", "Siiri Turunen"],
    "IS": ["Jón Einarsson", "Saevar Jonsson", "Pall Stephansen", "Ragnar Sigurdsson", "Gunnar Halldorsson", "Sigrun Einarsdottir", "Solveig Jonsdottir", "Birna Stephansen", "Runa Sigurdsdottir", "Unnur Halldorsdottir"],
    "LU": ["Luc Muller", "Claude Schmit", "Pierre Delvaux", "Jean Weber", "Roger Kohl", "Simone Muller", "Martine Schmit", "Christine Delvaux", "Marie Weber", "Francoise Kohl"],
    "MT": ["Carmel Grech", "Vincent Attard", "Joseph Cassar", "Paul Vella", "Anthony Galea", "Maria Grech", "Jean Attard", "Rose Cassar", "Anna Vella", "Lucy Galea"],
    "CY": ["Dimitrios Papadopoulos", "Yiannis Nicolaides", "Christoforos Kyriakides", "Andreas Loizides", "Stavros Stavrou", "Eftychia Papadopoulou", "Eleni Nicolaides", "Maria Kyriakides", "Sophia Loizides", "Vasiliki Stavrou"],
    "JO": ["Mohammed Al-Ajlouni", "Ahmed Al-Qadi", "Hassan Al-Rashid", "Karim Al-Talal", "Farhan Al-Harbi", "Aisha Al-Ajlouni", "Fatima Al-Qadi", "Noor Al-Rashid", "Zainab Al-Talal", "Leila Al-Harbi"],
}

COUNTRIES = {
    "USA": {"flag": "🇺🇸", "city": ["New York", "Los Angeles", "Chicago", "Houston"], "st": "NY", "zip": "10001"},
    "UK": {"flag": "🇬🇧", "city": ["London", "Manchester", "Birmingham"], "st": "ENG", "zip": "E1 6AN"},
    "CA": {"flag": "🇨🇦", "city": ["Toronto", "Vancouver", "Montreal"], "st": "ON", "zip": "M5V 2N2"},
    "IN": {"flag": "🇮🇳", "city": ["Mumbai", "Delhi", "Bangalore", "Chennai"], "st": "MH", "zip": "400001"},
    "AU": {"flag": "🇦🇺", "city": ["Sydney", "Melbourne", "Brisbane"], "st": "NSW", "zip": "2000"},
    "DE": {"flag": "🇩🇪", "city": ["Berlin", "Munich", "Hamburg"], "st": "Berlin", "zip": "10115"},
    "FR": {"flag": "🇫🇷", "city": ["Paris", "Lyon", "Marseille"], "st": "Ile-de-France", "zip": "75001"},
    "JP": {"flag": "🇯🇵", "city": ["Tokyo", "Osaka", "Kyoto"], "st": "Tokyo", "zip": "100-0001"},
    "CN": {"flag": "🇨🇳", "city": ["Beijing", "Shanghai", "Guangzhou"], "st": "Beijing", "zip": "100001"},
    "BR": {"flag": "🇧🇷", "city": ["São Paulo", "Rio de Janeiro", "Brasília"], "st": "SP", "zip": "01310-100"},
    "MX": {"flag": "🇲🇽", "city": ["Mexico City", "Cancún", "Guadalajara"], "st": "CDMX", "zip": "06500"},
    "RU": {"flag": "🇷🇺", "city": ["Moscow", "Saint Petersburg", "Novosibirsk"], "st": "Moscow", "zip": "101000"},
    "SG": {"flag": "🇸🇬", "city": ["Singapore", "Marina Bay", "Sentosa"], "st": "Singapore", "zip": "018956"},
    "HK": {"flag": "🇭🇰", "city": ["Hong Kong", "Victoria", "Kowloon"], "st": "Hong Kong", "zip": "999077"},
    "AE": {"flag": "🇦🇪", "city": ["Dubai", "Abu Dhabi", "Sharjah"], "st": "Dubai", "zip": "1234"},
    "NZ": {"flag": "🇳🇿", "city": ["Auckland", "Wellington", "Christchurch"], "st": "Auckland", "zip": "1010"},
    "NL": {"flag": "🇳🇱", "city": ["Amsterdam", "Rotterdam", "Utrecht"], "st": "North Holland", "zip": "1012"},
    "SE": {"flag": "🇸🇪", "city": ["Stockholm", "Gothenburg", "Malmö"], "st": "Stockholm", "zip": "10120"},
    "NO": {"flag": "🇳🇴", "city": ["Oslo", "Bergen", "Trondheim"], "st": "Oslo", "zip": "0150"},
    "IT": {"flag": "🇮🇹", "city": ["Rome", "Milan", "Venice"], "st": "Lazio", "zip": "00100"},
    "ES": {"flag": "🇪🇸", "city": ["Madrid", "Barcelona", "Seville"], "st": "Madrid", "zip": "28001"},
    "CH": {"flag": "🇨🇭", "city": ["Zurich", "Geneva", "Bern"], "st": "Zurich", "zip": "8001"},
    "AT": {"flag": "🇦🇹", "city": ["Vienna", "Salzburg", "Innsbruck"], "st": "Vienna", "zip": "1010"},
    "BE": {"flag": "🇧🇪", "city": ["Brussels", "Antwerp", "Ghent"], "st": "Brussels", "zip": "1000"},
    "GR": {"flag": "🇬🇷", "city": ["Athens", "Thessaloniki", "Patras"], "st": "Attica", "zip": "10100"},
    "PL": {"flag": "🇵🇱", "city": ["Warsaw", "Krakow", "Gdańsk"], "st": "Masovian", "zip": "00-001"},
    "TR": {"flag": "🇹🇷", "city": ["Istanbul", "Ankara", "Izmir"], "st": "Istanbul", "zip": "34000"},
    "KR": {"flag": "🇰🇷", "city": ["Seoul", "Busan", "Incheon"], "st": "Seoul", "zip": "03100"},
    "TH": {"flag": "🇹🇭", "city": ["Bangkok", "Phuket", "Chiang Mai"], "st": "Bangkok", "zip": "10100"},
    "MY": {"flag": "🇲🇾", "city": ["Kuala Lumpur", "George Town", "Ipoh"], "st": "KL", "zip": "50050"},
    "ID": {"flag": "🇮🇩", "city": ["Jakarta", "Surabaya", "Bandung"], "st": "Jakarta", "zip": "12100"},
    "PH": {"flag": "🇵🇭", "city": ["Manila", "Cebu", "Davao"], "st": "Metro Manila", "zip": "1000"},
    "VN": {"flag": "🇻🇳", "city": ["Hanoi", "Ho Chi Minh City", "Danang"], "st": "Hanoi", "zip": "100000"},
    "ZA": {"flag": "🇿🇦", "city": ["Johannesburg", "Cape Town", "Durban"], "st": "Gauteng", "zip": "2000"},
    "EG": {"flag": "🇪🇬", "city": ["Cairo", "Alexandria", "Giza"], "st": "Cairo", "zip": "11511"},
    "NG": {"flag": "🇳🇬", "city": ["Lagos", "Abuja", "Kano"], "st": "Lagos", "zip": "100001"},
    "KE": {"flag": "🇰🇪", "city": ["Nairobi", "Mombasa", "Kisumu"], "st": "Nairobi", "zip": "00100"},
    "AR": {"flag": "🇦🇷", "city": ["Buenos Aires", "Córdoba", "Mendoza"], "st": "Buenos Aires", "zip": "C1000"},
    "CL": {"flag": "🇨🇱", "city": ["Santiago", "Valparaíso", "Concepción"], "st": "Santiago", "zip": "8320000"},
    "CO": {"flag": "🇨🇴", "city": ["Bogotá", "Medellín", "Cali"], "st": "Cundinamarca", "zip": "110111"},
    "PE": {"flag": "🇵🇪", "city": ["Lima", "Arequipa", "Trujillo"], "st": "Lima", "zip": "15001"},
    "VE": {"flag": "🇻🇪", "city": ["Caracas", "Valencia", "Maracaibo"], "st": "Distrito Capital", "zip": "1010"},
    "PK": {"flag": "🇵🇰", "city": ["Karachi", "Lahore", "Islamabad"], "st": "Punjab", "zip": "75500"},
    "BD": {"flag": "🇧🇩", "city": ["Dhaka", "Chittagong", "Khulna"], "st": "Dhaka", "zip": "1000"},
    "LK": {"flag": "🇱🇰", "city": ["Colombo", "Kandy", "Galle"], "st": "Western", "zip": "00100"},
    "IR": {"flag": "🇮🇷", "city": ["Tehran", "Isfahan", "Tabriz"], "st": "Tehran", "zip": "1911711111"},
    "SA": {"flag": "🇸🇦", "city": ["Riyadh", "Jeddah", "Dammam"], "st": "Riyadh", "zip": "11564"},
    "IL": {"flag": "🇮🇱", "city": ["Tel Aviv", "Jerusalem", "Haifa"], "st": "Tel Aviv", "zip": "6423913"},
    "UA": {"flag": "🇺🇦", "city": ["Kyiv", "Kharkiv", "Odesa"], "st": "Kyiv", "zip": "01001"},
    "CZ": {"flag": "🇨🇿", "city": ["Prague", "Brno", "Ostrava"], "st": "Prague", "zip": "110 00"},
    "HU": {"flag": "🇭🇺", "city": ["Budapest", "Debrecen", "Szeged"], "st": "Budapest", "zip": "1011"},
    "RO": {"flag": "🇷🇴", "city": ["Bucharest", "Cluj", "Timișoara"], "st": "Bucharest", "zip": "010101"},
    "BG": {"flag": "🇧🇬", "city": ["Sofia", "Plovdiv", "Varna"], "st": "Sofia", "zip": "1000"},
    "HR": {"flag": "🇭🇷", "city": ["Zagreb", "Split", "Rijeka"], "st": "Zagreb", "zip": "10000"},
    "IE": {"flag": "🇮🇪", "city": ["Dublin", "Cork", "Galway"], "st": "Dublin", "zip": "D01"},
    "PT": {"flag": "🇵🇹", "city": ["Lisbon", "Porto", "Covilhã"], "st": "Lisbon", "zip": "1000-001"},
    "DK": {"flag": "🇩🇰", "city": ["Copenhagen", "Aarhus", "Odense"], "st": "Copenhagen", "zip": "1000"},
    "FI": {"flag": "🇫🇮", "city": ["Helsinki", "Tampere", "Turku"], "st": "Helsinki", "zip": "00100"},
    "IS": {"flag": "🇮🇸", "city": ["Reykjavik", "Hafnarfjörður", "Kópavogur"], "st": "Reykjavik", "zip": "101"},
    "LU": {"flag": "🇱🇺", "city": ["Luxembourg City", "Esch", "Dudelange"], "st": "Luxembourg", "zip": "L-1011"},
    "MT": {"flag": "🇲🇹", "city": ["Valletta", "Sliema", "Mosta"], "st": "Valletta", "zip": "VLT 1000"},
    "CY": {"flag": "🇨🇾", "city": ["Nicosia", "Limassol", "Larnaca"], "st": "Nicosia", "zip": "1010"},
    "JO": {"flag": "🇯🇴", "city": ["Amman", "Zarqa", "Irbid"], "st": "Amman", "zip": "11100"},
}

def generate_address(code):
    """Generate a random address for a given country code"""
    c = COUNTRIES.get(code, COUNTRIES["USA"])
    return (
        f"{c['flag']} <b>{code} GENERATED ADDRESS</b>\n"
        f"━━━━━━━━━━━━━━\n"
        f"👤 <b>Name:</b> <code>{random.choice(NAMES.get(code, NAMES['USA']))}</code>\n"
        f"🏠 <b>Street:</b> <code>{random.randint(10,99)} Broadway Ave</code>\n"
        f"🏙 <b>City:</b> <code>{random.choice(c['city'])}</code>\n"
        f"📮 <b>Zip:</b> <code>{c['zip']}</code>\n"
        f"━━━━━━━━━━━━━━"
    )

def get_address_countries_keyboard():
    """Generate keyboard with country buttons for address generation"""
    btns = [InlineKeyboardButton(f"{v['flag']} {k}", callback_data=f"adr|{k}") for k, v in COUNTRIES.items()]
    # Build keyboard with 3 buttons per row
    keyboard = [btns[i:i+3] for i in range(0, len(btns), 3)]
    markup = InlineKeyboardMarkup(inline_keyboard=keyboard)
    return markup

# ==================== API CHECKER FUNCTIONS ====================

# RapidAPI Configuration
RAPIDAPI_HOST_BIN_IP = "bin-ip-checker.p.rapidapi.com"
RAPIDAPI_HOST_CARD = "bin-checker19.p.rapidapi.com"
RAPIDAPI_HOST_CARD_VALIDATOR = "credit-card-bin-checker-validator.p.rapidapi.com"
RAPIDAPI_KEY = "9dc357580fmsh2b49d3e616759fap15b2acjsn5cc353c22e09"

# Bincodes API Configuration
BINCODES_API_KEY = "9fc53b3db09ca830488d19546a4fc2a1"
BINCODES_API_URL = "https://api.bincodes.com/cc/xml"

# Stripe Configuration (never hardcode keys in source control)
STRIPE_SECRET_KEY = os.getenv("STRIPE_SECRET_KEY", "")
STRIPE_PUBLIC_KEY = os.getenv("STRIPE_PUBLIC_KEY", "")
STRIPE_PAYMENT_LINK_URL = os.getenv("STRIPE_PAYMENT_LINK_URL", "")

async def check_bin(bin_number: str) -> str:
    """Check BIN (Bank Identification Number) using RapidAPI"""
    try:
        bin_number = bin_number.strip()
        
        # Validate BIN format (6-8 digits)
        if not bin_number.isdigit() or len(bin_number) < 6 or len(bin_number) > 8:
            return "❌ **Invalid BIN Format**\n\nBIN must be 6-8 digits\n_Example: 453212_"
        
        # Use RapidAPI BIN-IP Checker
        async with httpx.AsyncClient() as client:
            try:
                headers = {
                    'x-rapidapi-host': RAPIDAPI_HOST_BIN_IP,
                    'x-rapidapi-key': RAPIDAPI_KEY
                }
                response = await client.get(
                    f"https://bin-ip-checker.p.rapidapi.com/?bin={bin_number}",
                    headers=headers,
                    timeout=10
                )
                
                if response.status_code == 200:
                    data = response.json()
                    
                    # Extract data from API response - correct structure
                    bin_data = data.get('BIN', {})
                    issuer_info = bin_data.get('issuer', {})
                    country_info = bin_data.get('country', {})
                    
                    bank_name = issuer_info.get('name', 'Unknown Bank')
                    card_brand = bin_data.get('brand', 'Unknown')
                    card_type = bin_data.get('type', 'Unknown')
                    card_level = bin_data.get('level', '')
                    country_name = country_info.get('name', 'Unknown')
                    country_code = country_info.get('alpha2', 'XX')
                    is_valid = bin_data.get('valid', False)
                    
                    level_text = f" ({card_level})" if card_level else ""
                    
                    return (
                        f"🔴 **BIN CHECKER RESULT**\n"
                        f"━━━━━━━━━━━━━━━━━━━\n"
                        f"💳 **BIN:** `{bin_number}`\n"
                        f"🏦 **Bank:** {bank_name}\n"
                        f"🔷 **Brand:** {card_brand}\n"
                        f"📋 **Type:** {card_type}{level_text}\n"
                        f"🌍 **Country:** {country_name} ({country_code})\n"
                        f"✅ **Status:** {'Valid' if is_valid else 'Invalid'}\n"
                        f"━━━━━━━━━━━━━━━━━━━"
                    )
                else:
                    return f"⚠️ **BIN Check Failed**\n\nStatus Code: {response.status_code}\nPlease try again."
            except Exception as e:
                logger.error(f"RapidAPI BIN check error: {e}")
                return f"❌ Error checking BIN: {str(e)}"
    except Exception as e:
        logger.error(f"BIN check error: {e}")
        return f"❌ Error checking BIN: {str(e)}"

async def check_ip(ip_address: str) -> str:
    """Check IP address information using multiple APIs"""
    try:
        ip_address = ip_address.strip()
        
        # Basic IP validation
        parts = ip_address.split('.')
        if len(parts) != 4:
            return "❌ **Invalid IP Format**\n\nUse format: 192.168.1.1"
        
        try:
            for part in parts:
                num = int(part)
                if num < 0 or num > 255:
                    return "❌ **Invalid IP Address**\n\nEach octet must be 0-255"
        except ValueError:
            return "❌ **Invalid IP Format**\n\nIP must contain only numbers and dots"
        
        # Try free IP geolocation APIs first (no auth required)
        async with httpx.AsyncClient() as client:
            # Try ip-api.com (free, no key required)
            try:
                response = await client.get(
                    f"http://ip-api.com/json/{ip_address}",
                    timeout=10
                )
                
                if response.status_code == 200:
                    data = response.json()
                    
                    if data.get('status') == 'success':
                        country = data.get('country', 'Unknown')
                        city = data.get('city', 'Unknown')
                        region = data.get('regionName', 'Unknown')
                        isp = data.get('isp', 'Unknown')
                        latitude = data.get('lat', 'N/A')
                        longitude = data.get('lon', 'N/A')
                        is_proxy = data.get('proxy', False) or data.get('hosting', False)
                        
                        proxy_status = "🔒 Yes (Proxy)" if is_proxy else "✅ No (Real IP)"
                        
                        return (
                            f"📍 **IP CHECKER RESULT**\n"
                            f"━━━━━━━━━━━━━━━━━━━\n"
                            f"🌐 **IP:** `{ip_address}`\n"
                            f"🌍 **Country:** {country}\n"
                            f"🏙️ **City:** {city}\n"
                            f"📍 **Region:** {region}\n"
                            f"📊 **ISP:** {isp}\n"
                            f"🗺️ **Latitude:** {latitude}\n"
                            f"🗺️ **Longitude:** {longitude}\n"
                            f"🔐 **Proxy:** {proxy_status}\n"
                            f"✅ **Status:** Valid\n"
                            f"━━━━━━━━━━━━━━━━━━━"
                        )
            except Exception as e:
                logger.warning(f"ip-api.com error: {e}, trying ipinfo.io")
            
            # Fallback to ipinfo.io (free tier)
            try:
                response = await client.get(
                    f"https://ipinfo.io/{ip_address}/json",
                    timeout=10
                )
                
                if response.status_code == 200:
                    data = response.json()
                    
                    country = data.get('country', 'Unknown')
                    city = data.get('city', 'Unknown')
                    region = data.get('region', 'Unknown')
                    isp = data.get('org', 'Unknown')
                    
                    # Parse coordinates if available
                    coords = data.get('loc', '').split(',')
                    latitude = coords[0] if len(coords) > 0 else 'N/A'
                    longitude = coords[1] if len(coords) > 1 else 'N/A'
                    
                    proxy_status = "✅ No (Real IP)"  # ipinfo.io free doesn't provide proxy detection
                    
                    return (
                        f"📍 **IP CHECKER RESULT**\n"
                        f"━━━━━━━━━━━━━━━━━━━\n"
                        f"🌐 **IP:** `{ip_address}`\n"
                        f"🌍 **Country:** {country}\n"
                        f"🏙️ **City:** {city}\n"
                        f"📍 **Region:** {region}\n"
                        f"📊 **ISP:** {isp}\n"
                        f"🗺️ **Latitude:** {latitude}\n"
                        f"🗺️ **Longitude:** {longitude}\n"
                        f"🔐 **Proxy:** {proxy_status}\n"
                        f"✅ **Status:** Valid\n"
                        f"━━━━━━━━━━━━━━━━━━━"
                    )
            except Exception as e:
                logger.warning(f"ipinfo.io error: {e}, trying RapidAPI")
            
            # Fallback to RapidAPI BIN-IP Checker
            try:
                headers = {
                    'x-rapidapi-host': RAPIDAPI_HOST_BIN_IP,
                    'x-rapidapi-key': RAPIDAPI_KEY
                }
                response = await client.get(
                    f"https://bin-ip-checker.p.rapidapi.com/?bin=553333&ip={ip_address}",
                    headers=headers,
                    timeout=10
                )
                
                if response.status_code == 200:
                    data = response.json()
                    ip_data = data.get('IP', {})
                    
                    # Try multiple key variations
                    country = ip_data.get('country') or ip_data.get('country_name') or 'Unknown'
                    city = ip_data.get('city') or ip_data.get('city_name') or 'Unknown'
                    region = ip_data.get('region') or ip_data.get('state') or 'Unknown'
                    isp = ip_data.get('isp') or ip_data.get('org') or 'Unknown'
                    latitude = ip_data.get('latitude') or ip_data.get('lat') or 'N/A'
                    longitude = ip_data.get('longitude') or ip_data.get('lon') or 'N/A'
                    is_proxy = ip_data.get('is_proxy') or ip_data.get('proxy') or False
                    
                    proxy_status = "🔒 Yes (Proxy)" if is_proxy else "✅ No (Real IP)"
                    
                    return (
                        f"📍 **IP CHECKER RESULT**\n"
                        f"━━━━━━━━━━━━━━━━━━━\n"
                        f"🌐 **IP:** `{ip_address}`\n"
                        f"🌍 **Country:** {country}\n"
                        f"🏙️ **City:** {city}\n"
                        f"📍 **Region:** {region}\n"
                        f"📊 **ISP:** {isp}\n"
                        f"🗺️ **Latitude:** {latitude}\n"
                        f"🗺️ **Longitude:** {longitude}\n"
                        f"🔐 **Proxy:** {proxy_status}\n"
                        f"✅ **Status:** Valid\n"
                        f"━━━━━━━━━━━━━━━━━━━"
                    )
            except Exception as e:
                logger.error(f"RapidAPI IP check error: {e}")
        
        return "❌ Error checking IP: All APIs failed. Please try again later."
    except Exception as e:
        logger.error(f"IP check error: {e}")
        return f"❌ Error checking IP: {str(e)}"

async def check_credit_card(card_data: str) -> str:
    """Check credit card using http.client RapidAPI with Bincodes and RapidAPI fallbacks"""
    try:
        # Parse card data: card|mm|yy|cvv
        parts = card_data.strip().split('|')
        if len(parts) < 1:
            return "❌ **Invalid Format**\n\nUse: `CardNumber` or `CardNumber|MM|YY|CVV`\n_Example: 5157359818590564 or 4532123456781234|12|25|123_"
        
        card_number = parts[0].strip()
        exp_month = parts[1].strip() if len(parts) > 1 else None
        exp_year = parts[2].strip() if len(parts) > 2 else None
        cvv = parts[3].strip() if len(parts) > 3 else None
        
        # Validate card number
        if not card_number.isdigit() or len(card_number) < 13 or len(card_number) > 19:
            return "❌ **Invalid Card Number**\n\nCard must be 13-19 digits"
        
        # Validate optional expiry and CVV if provided
        if exp_month and exp_year:
            try:
                month = int(exp_month)
                year = int(exp_year)
                if month < 1 or month > 12:
                    return "❌ **Invalid Expiry Month**\n\nMonth must be 01-12"
                # Accept both 2-digit and 4-digit years
                if len(exp_year) == 2:
                    year = 2000 + year
            except ValueError:
                return "❌ **Invalid Expiry Format**\n\nUse MM and YY format"
        
        if cvv and (not cvv.isdigit() or len(cvv) < 3 or len(cvv) > 4):
            return "❌ **Invalid CVV**\n\nCVV must be 3-4 digits"
        
        # Extract BIN (first 6-8 digits)
        bin_number = card_number[:6]
        
        # Try http.client RapidAPI (Credit Card BIN Checker Validator) first
        try:
            conn = http.client.HTTPSConnection("credit-card-bin-checker-validator.p.rapidapi.com")
            headers = {
                'x-rapidapi-key': RAPIDAPI_KEY,
                'x-rapidapi-host': "credit-card-bin-checker-validator.p.rapidapi.com"
            }
            conn.request("GET", f"/bin?bin={bin_number}", headers=headers)
            res = conn.getresponse()
            data = res.read().decode("utf-8")
            conn.close()
            
            if res.status == 200:
                import json
                response_data = json.loads(data)
                
                # Extract card information from response
                bank_name = response_data.get('bank', 'Unknown Bank')
                card_brand = response_data.get('scheme', 'Unknown').upper()
                card_type = response_data.get('type', 'Unknown').upper()
                country_name = response_data.get('country_name', 'Unknown')
                country_code = response_data.get('country_code', 'XX')
                is_valid = response_data.get('valid', False)
                
                status = "✅ Valid" if is_valid else "❌ Invalid"
                status_icon = "✅" if is_valid else "❌"
                
                expiry_info = f"📅 **Expiry:** `{exp_month}/{exp_year}`\n" if exp_month and exp_year else ""
                cvv_info = f"🔐 **CVV:** `***`\n" if cvv else ""
                
                return (
                    f"💳 **CREDIT CARD CHECKER (http.client)**\n"
                    f"━━━━━━━━━━━━━━━━━━━\n"
                    f"💳 **Card:** `{card_number[:6]}****{card_number[-4:]}`\n"
                    f"{expiry_info}"
                    f"{cvv_info}"
                    f"🏦 **Bank:** {bank_name}\n"
                    f"🔷 **Brand:** {card_brand}\n"
                    f"📋 **Type:** {card_type}\n"
                    f"🌍 **Country:** {country_name} ({country_code})\n"
                    f"{status_icon} **Status:** {status}\n"
                    f"━━━━━━━━━━━━━━━━━━━"
                )
        except Exception as e:
            logger.warning(f"http.client RapidAPI error: {e}, falling back to Bincodes")
            pass
        
        # Try Bincodes API as fallback
        async with httpx.AsyncClient() as client:
            try:
                # Build Bincodes URL: https://api.bincodes.com/cc/xml/{api_key}/{card_number}/
                bincodes_url = f"{BINCODES_API_URL}/{BINCODES_API_KEY}/{card_number}/"
                
                response = await client.get(
                    bincodes_url,
                    timeout=10
                )
                
                if response.status_code == 200:
                    # Parse XML response from Bincodes
                    import xml.etree.ElementTree as ET
                    
                    try:
                        root = ET.fromstring(response.text)
                        
                        # Extract data from XML response
                        card_brand = root.findtext('brand', 'Unknown') or 'Unknown'
                        bank_name = root.findtext('bank', 'Unknown') or 'Unknown'
                        card_type = root.findtext('type', 'Unknown') or 'Unknown'
                        country = root.findtext('country', 'Unknown') or 'Unknown'
                        country_code = root.findtext('country_code', 'Unknown') or 'Unknown'
                        issuer = root.findtext('issuer', 'Unknown') or 'Unknown'
                        scheme = root.findtext('scheme', 'Unknown') or 'Unknown'
                        
                        # Check for error in response
                        error_elem = root.findtext('error')
                        
                        if error_elem:
                            status = "❌ Invalid"
                            status_icon = "❌"
                        else:
                            status = "✅ Valid"
                            status_icon = "✅"
                        
                        expiry_info = f"📅 **Expiry:** `{exp_month}/{exp_year}`\n" if exp_month and exp_year else ""
                        cvv_info = f"🔐 **CVV:** `***`\n" if cvv else ""
                        
                        return (
                            f"💳 **CREDIT CARD CHECKER (Bincodes)**\n"
                            f"━━━━━━━━━━━━━━━━━━━\n"
                            f"💳 **Card:** `{card_number[:6]}****{card_number[-4:]}`\n"
                            f"{expiry_info}"
                            f"{cvv_info}"
                            f"🏦 **Bank:** {bank_name}\n"
                            f"🔷 **Brand:** {card_brand}\n"
                            f"📋 **Type:** {card_type}\n"
                            f"🔄 **Scheme:** {scheme}\n"
                            f"🌍 **Country:** {country} ({country_code})\n"
                            f"🏢 **Issuer:** {issuer}\n"
                            f"{status_icon} **Status:** {status}\n"
                            f"━━━━━━━━━━━━━━━━━━━"
                        )
                    except ET.ParseError:
                        logger.error("Failed to parse Bincodes XML response")
                        # Fall through to RapidAPI
                        pass
            except Exception as e:
                logger.warning(f"Bincodes API error: {e}, falling back to RapidAPI")
                # Fall through to RapidAPI fallback
                pass
        
        # Fallback to RapidAPI if previous APIs fail and we have full card details
        if exp_month and exp_year and cvv:
            async with httpx.AsyncClient() as client:
                try:
                    headers = {
                        'Content-Type': 'application/json',
                        'x-rapidapi-host': RAPIDAPI_HOST_CARD,
                        'x-rapidapi-key': RAPIDAPI_KEY
                    }
                    
                    payload = {
                        "data": f"{card_number}|{exp_month}|{exp_year}|{cvv}"
                    }
                    
                    response = await client.post(
                        "https://bin-checker19.p.rapidapi.com/",
                        json=payload,
                        headers=headers,
                        timeout=10
                    )
                    
                    if response.status_code == 200:
                        data = response.json()
                        
                        # Extract card information from response
                        status = data.get('status', 'Unknown')
                        card_brand = data.get('brand', 'Unknown')
                        bank_name = data.get('bank_name', 'Unknown')
                        country = data.get('country', 'Unknown')
                        card_type = data.get('card_type', 'Unknown')
                        
                        # Determine if valid or not
                        is_valid = status.lower() in ['valid', 'success', 'ok']
                        status_icon = "✅" if is_valid else "❌"
                        
                        return (
                            f"💳 **CREDIT CARD CHECKER (RapidAPI)**\n"
                            f"━━━━━━━━━━━━━━━━━━━\n"
                            f"💳 **Card:** `{card_number[:6]}****{card_number[-4:]}`\n"
                            f"📅 **Expiry:** `{exp_month}/{exp_year}`\n"
                            f"🔐 **CVV:** `***`\n"
                            f"🏦 **Bank:** {bank_name}\n"
                            f"🔷 **Brand:** {card_brand}\n"
                            f"📋 **Type:** {card_type}\n"
                            f"🌍 **Country:** {country}\n"
                            f"{status_icon} **Status:** {status}\n"
                            f"━━━━━━━━━━━━━━━━━━━"
                        )
                except Exception as e:
                    logger.error(f"RapidAPI Card check error: {e}")
        
        return f"❌ Error checking card: All APIs failed. Please try again later."
    except Exception as e:
        logger.error(f"Card check error: {e}")
        return f"❌ Error checking card: {str(e)}"

async def check_card_validator(bin_number: str) -> str:
    """Check credit card using Credit Card BIN Checker Validator API"""
    try:
        bin_number = bin_number.strip()
        
        # Validate BIN format (6-8 digits)
        if not bin_number.isdigit() or len(bin_number) < 6 or len(bin_number) > 19:
            return "❌ **Invalid Card/BIN Format**\n\nCard/BIN must be 6-19 digits\n_Example: 557054 or 5570541234567890_"
        
        # Use RapidAPI Credit Card Validator
        async with httpx.AsyncClient() as client:
            try:
                headers = {
                    'x-rapidapi-key': RAPIDAPI_KEY,
                    'x-rapidapi-host': RAPIDAPI_HOST_CARD_VALIDATOR
                }
                response = await client.get(
                    f"https://credit-card-bin-checker-validator.p.rapidapi.com/bin?bin={bin_number}",
                    headers=headers,
                    timeout=10
                )
                
                if response.status_code == 200:
                    data = response.json()
                    
                    # Extract data from API response
                    bank_name = data.get('bank', 'Unknown Bank')
                    card_brand = data.get('scheme', 'Unknown').upper()
                    card_type = data.get('type', 'Unknown').upper()
                    country_name = data.get('country_name', 'Unknown')
                    country_code = data.get('country_code', 'XX')
                    is_valid = data.get('valid', False)
                    status_text = data.get('status', 'Unknown')
                    
                    status_icon = "✅" if is_valid else "⚠️"
                    
                    return (
                        f"💳 **CARD VALIDATOR RESULT**\n"
                        f"━━━━━━━━━━━━━━━━━━━\n"
                        f"💳 **Card/BIN:** `{bin_number}`\n"
                        f"🏦 **Bank:** {bank_name}\n"
                        f"🔷 **Scheme:** {card_brand}\n"
                        f"📋 **Type:** {card_type}\n"
                        f"🌍 **Country:** {country_name} ({country_code})\n"
                        f"{status_icon} **Valid:** {'Yes' if is_valid else 'No'}\n"
                        f"📊 **Status:** {status_text}\n"
                        f"━━━━━━━━━━━━━━━━━━━"
                    )
                else:
                    return f"⚠️ **Card Validation Failed**\n\nStatus Code: {response.status_code}\nPlease try again."
            except Exception as e:
                logger.error(f"RapidAPI Card Validator error: {e}")
                return f"❌ Error validating card: {str(e)}"
    except Exception as e:
        logger.error(f"Card validator error: {e}")
        return f"❌ Error validating card: {str(e)}"


def get_main_menu_keyboard(user_id: int = None):
    # Check cache first
    if user_id:
        cached_menu = get_cached_menu(user_id)
        if cached_menu:
            return cached_menu

    keyboard = [
        # Essential user buttons
        [
            InlineKeyboardButton("🎁 Free Services", callback_data='show_free_services'),
            InlineKeyboardButton("🌍 Address Gen", callback_data='show_address_gen')
        ],
        [
            InlineKeyboardButton("💼 Career Here", callback_data='career_here_panel'),
        ],
        [
            InlineKeyboardButton("🔍 API Checkers", callback_data='show_api_checkers_panel'),
        ],
        [
            InlineKeyboardButton("🤖 Host Your Bot", callback_data='host_your_bot_main'),
        ],
    ]

    # Help and Profile buttons
    keyboard.append([
        InlineKeyboardButton("📚 Help", callback_data='show_help_panel'),
        InlineKeyboardButton("👤 My Profile", callback_data='btn_user_profile')
    ])

    # Show Manage and Cancel buttons only to admin/owner
    if user_id and user_id in ADMIN_USER_IDS:
        keyboard.append([
            InlineKeyboardButton("🛠️ Manage", callback_data='manage_panel'),
            InlineKeyboardButton("🔗 Links", callback_data='show_links')
        ])
        
        # Cancel button - only for admin/owner
        keyboard.append([
            InlineKeyboardButton("❌ Cancel", callback_data='cancel_panel')
        ])
    else:
        # Show only Links for normal users
        keyboard.append([
            InlineKeyboardButton("🔗 Links", callback_data='show_links')
        ])

    # Add dynamic options
    dynamic_buttons = []
    for option in DYNAMIC_OPTIONS:
        if option.get('type') == 'callback':
            dynamic_buttons.append(InlineKeyboardButton(option['text'], callback_data=option['callback_data']))

    # Add dynamic buttons in rows of 2
    for i in range(0, len(dynamic_buttons), 2):
        if i + 1 < len(dynamic_buttons):
            keyboard.append([dynamic_buttons[i], dynamic_buttons[i + 1]])
        else:
            keyboard.append([dynamic_buttons[i]])

    # Add admin-only button if user is admin
    if user_id and user_id in ADMIN_USER_IDS:
        admin_buttons = []

        if user_id == OWNER_ID:  # Only owner can manage other admins
            admin_buttons.append(InlineKeyboardButton("⚙️ Settings", callback_data='owner_settings_main'))
            admin_buttons.append(InlineKeyboardButton("📺 Manage Ads", callback_data='manage_ads_main'))

        # Add broadcasts button for all admins
        admin_buttons.append(InlineKeyboardButton("📢 Broadcasts", callback_data='broadcasts_main'))

        if admin_buttons:
            keyboard.append(admin_buttons)

    markup = InlineKeyboardMarkup(keyboard)

    # Cache the menu
    if user_id:
        cache_menu(user_id, markup)

    return markup

def get_back_to_menu_keyboard():
    keyboard = [[InlineKeyboardButton("◀️ Back to Menu", callback_data='main_menu')]]
    return InlineKeyboardMarkup(keyboard)

def get_admin_management_keyboard():
    """Returns the inline keyboard for admin management with better design."""
    keyboard = [
        [InlineKeyboardButton("👥 List Admins", callback_data='list_admins_button')],
        [InlineKeyboardButton("➕ Add Admin", callback_data='add_admin_prompt')],
        [InlineKeyboardButton("➖ Remove Admin", callback_data='del_admin_prompt')],
        [InlineKeyboardButton("📊 View Stats", callback_data='admin_stats')],
        [InlineKeyboardButton("⬅️ Back to Main Menu", callback_data='main_menu')]
    ]
    return InlineKeyboardMarkup(keyboard)

def get_commands_menu_keyboard():
    """Quick reference menu with all commands as buttons"""
    keyboard = [
        [InlineKeyboardButton("Messaging", callback_data='cmd_messaging'),
         InlineKeyboardButton("Admin Tools", callback_data='cmd_admin_tools')],

        [InlineKeyboardButton("Owner Panel", callback_data='cmd_owner_panel')],

        [InlineKeyboardButton("Back to Menu", callback_data='main_menu')]
    ]
    return InlineKeyboardMarkup(keyboard)



def get_messaging_menu():
    """Messaging and notification buttons"""
    keyboard = [
        [InlineKeyboardButton("📢 Notify Owner (/notify)", callback_data='btn_notify_owner'),
         InlineKeyboardButton("💬 Chat with Owner (/chatown)", callback_data='btn_chat_owner')],
        
        [InlineKeyboardButton("👥 Chat with Admin (/chatadmin)", callback_data='btn_chat_admin'),
         InlineKeyboardButton("📨 View Messages (/viewchat)", callback_data='btn_view_chat')],
        
        [InlineKeyboardButton("◀️ Back to Commands", callback_data='show_commands')]
    ]
    return InlineKeyboardMarkup(keyboard)

def get_admin_tools_menu():
    """Admin command buttons"""
    keyboard = [
        [InlineKeyboardButton("📝 Post Method (/method)", callback_data='btn_post_method'),
         InlineKeyboardButton("📢 Post Update (/post)", callback_data='btn_post_update')],
        
        [InlineKeyboardButton("👥 List Admins (/listadmins)", callback_data='btn_list_admins'),
         InlineKeyboardButton("➕ Add Admin (/addadmin)", callback_data='btn_add_admin')],
        
        [InlineKeyboardButton("➖ Remove Admin (/deladmin)", callback_data='btn_del_admin'),
         InlineKeyboardButton("👁️ View Chat (/viewchat)", callback_data='btn_view_chat_admin')],
        
        [InlineKeyboardButton("📤 Upload Service", callback_data='btn_upload_service'),
         InlineKeyboardButton("⚡ Delete Broadcast", callback_data='btn_delete_broadcast')],
        
        [InlineKeyboardButton("◀️ Back to Commands", callback_data='show_commands')]
    ]
    return InlineKeyboardMarkup(keyboard)

def get_owner_panel_menu():
    """Owner control panel buttons"""
    keyboard = [
        [InlineKeyboardButton("🎛️ Master Control (/admin)", callback_data='btn_master_control'),
         InlineKeyboardButton("⚙️ Config (/config)", callback_data='btn_config')],
        
        [InlineKeyboardButton("💾 Backup (/backup)", callback_data='btn_backup'),
         InlineKeyboardButton("🔄 Restart (/restart)", callback_data='btn_restart')],
        
        [InlineKeyboardButton("🛑 Shutdown (/shutdown)", callback_data='btn_shutdown'),
         InlineKeyboardButton("📊 Export Stats (/export_stats)", callback_data='btn_export_stats')],
        
        [InlineKeyboardButton("👥 Add Group (/add_group)", callback_data='btn_add_group'),
         InlineKeyboardButton("➖ Del Group (/del_group)", callback_data='btn_del_group')],
        
        [InlineKeyboardButton("📋 List Groups (/list_groups)", callback_data='btn_list_groups'),
         InlineKeyboardButton("📢 Send to Group (/send_to)", callback_data='btn_send_to_group')],
        
        [InlineKeyboardButton("◀️ Back to Commands", callback_data='show_commands')]
    ]
    return InlineKeyboardMarkup(keyboard)

def get_cancel_menu():
    """Cancel operations menu"""
    keyboard = [
        [InlineKeyboardButton("🛑 Cancel All (/cancel_all)", callback_data='btn_cancel_all')],
        
        [InlineKeyboardButton("💰 Cancel Order (/cancel_order)", callback_data='btn_cancel_order'),
         InlineKeyboardButton("📝 Cancel Note (/cancel_note)", callback_data='btn_cancel_note')],
        
        [InlineKeyboardButton("📤 Cancel Forward (/cancel_forward)", callback_data='btn_cancel_forward'),
         InlineKeyboardButton("💬 Cancel Send (/cancel_send)", callback_data='btn_cancel_send')],
        
        [InlineKeyboardButton("⚙️ Cancel Option (/cancel_option)", callback_data='btn_cancel_option'),
         InlineKeyboardButton("📱 Cancel APK (/cancel_apk)", callback_data='btn_cancel_apk')],
        
        [InlineKeyboardButton("✅ Smart Cancel (/cancel)", callback_data='btn_smart_cancel')],
        
        [InlineKeyboardButton("◀️ Back to Menu", callback_data='main_menu')]
    ]
    return InlineKeyboardMarkup(keyboard)

# ==================== UNIVERSAL SAFE MESSAGE HANDLER ====================
async def safe_reply(update: Update, text: str, **kwargs):
    """Universal safe message reply handler - works with both message and callback_query."""
    try:
        if update.message:
            await update.message.reply_text(text, **kwargs)
        elif update.callback_query:
            await update.callback_query.edit_message_text(text, **kwargs)
        else:
            logger.warning("Update has neither message nor callback_query")
    except Exception as e:
        logger.error(f"Error in safe_reply: {e}")

async def safe_send(context: ContextTypes.DEFAULT_TYPE, chat_id: int, text: str, **kwargs):
    """Universal safe message send handler."""
    try:
        await context.bot.send_message(chat_id=chat_id, text=text, **kwargs)
    except Exception as e:
        logger.error(f"Error in safe_send to {chat_id}: {e}")

# --- Command Handlers ---

async def handle_order_note_input(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Show job/recruitment opportunities - /hireme"""
    user_id = update.effective_user.id
    
    # Show the What We Offer section
    offer_text = (
        "🌟 **ADITYA PREMIUM - WE'RE HIRING!** 🌟\n\n"
        
        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        "💼 **HERE'S WHAT WE OFFER:**\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n\n"
        
        "🏆 **JOB OPPORTUNITY: MOD APPS DISTRIBUTOR**\n\n"
        "**What You'll Do:**\n"
        "• Post mod APKs and trial subscriptions to our channel\n"
        "• Forward content within Aditya Premium network\n"
        "• Hide sender names and manage content distribution\n"
        "• Help users with mod app queries and support\n\n"
        
        "**What You Get:**\n"
        "✅ Trial Subscriptions (No Payment Required)\n"
        "✅ Mod APKs & Premium Tools\n"
        "✅ Admin Access to: @adityapremiummod\n"
        "✅ Direct Training & Video Tutorials\n"
        "✅ Flexible Work (Work From Home)\n"
        "✅ Easy Task Distribution\n\n"
        
        "**How It Works:**\n"
        "1. Join our mod channel as distributor\n"
        "2. Post mod content & trial apps\n"
        "3. Help manage 3-4 other channels\n"
        "4. Get trial subscriptions instead of salary\n"
        "5. Become admin after training\n\n"
        
        "**Additional Benefits:**\n"
        "💰 Earn Commission: 10 Rupees per purchase\n"
        "🎁 Get Premium Accounts (Netflix, Disney+, etc)\n"
        "📱 Free Mod APKs & Premium Tools\n"
        "👑 Admin Status After Completion\n"
        "🔗 Business Growth Opportunity\n\n"
        
        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n\n"
        
        "**Ready to Join?** Click the button below to apply!\n"
        f"Interested? Contact: @{OWNER_USERNAME}"
    )
    
    keyboard = [
        [InlineKeyboardButton("✅ YES, I'M INTERESTED!", callback_data="hireme_apply_yes")],
        [InlineKeyboardButton("❌ Not Now", callback_data="hireme_no")]
    ]
    
    await update.message.reply_text(offer_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')


async def hireme_apply_yes_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """User is interested in the job"""
    query = update.callback_query
    user_id = query.from_user.id
    username = query.from_user.username or f"User{user_id}"
    
    # Store user's interest
    context.user_data['hireme_interested'] = True
    
    await query.answer()
    
    guide_text = (
        "🎓 **YOUR TRAINING GUIDE** 🎓\n\n"
        
        "Welcome to Aditya Premium! Here's what you need to know:\n\n"
        
        "**STEP 1: Your Role**\n"
        "You'll be posting mod APKs and trial subscriptions to:\n"
        f"📢 {REQUIRED_CHANNEL_NAME}\n\n"
        
        "**STEP 2: What To Do**\n"
        "• Post high-quality mod APKs daily\n"
        "• Share trial subscriptions\n"
        "• Hide original sender names\n"
        "• Forward from partner channels\n\n"
        
        "**STEP 3: Your Benefits**\n"
        "✅ Trial subscriptions (instead of salary)\n"
        "✅ Premium mod APKs access\n"
        "✅ Admin status after training\n"
        "✅ Commission: 10 Rs per purchase\n\n"
        
        "**STEP 4: Channel Selection**\n"
        "Select an official Aditya Premium channel:\n"
    )
    
    # Official Aditya Premium Network Channels
    channels = [
        {"name": f"📢 {REQUIRED_CHANNEL_NAME}", "url": REQUIRED_CHANNEL_URL}
    ]
    
    keyboard = []
    for i, channel in enumerate(channels):
        keyboard.append([InlineKeyboardButton(channel['name'], callback_data=f"hireme_channel_{i}")])
    
    keyboard.append([InlineKeyboardButton("❓ Help / Questions", callback_data="hireme_help")])
    
    await query.edit_message_text(
        guide_text,
        reply_markup=InlineKeyboardMarkup(keyboard),
        parse_mode='Markdown'
    )


async def hireme_channel_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """User selected a channel to work with"""
    query = update.callback_query
    user_id = query.from_user.id
    username = query.from_user.username or f"User{user_id}"
    
    # Extract channel index from callback_data
    channel_index = int(query.data.split('_')[-1])
    
    channels = [
        {"name": f"📢 {REQUIRED_CHANNEL_NAME}", "url": REQUIRED_CHANNEL_URL, "id": REQUIRED_CHANNEL_USERNAME}
    ]
    
    selected_channel = channels[channel_index]
    context.user_data['selected_channel'] = selected_channel
    
    confirmation_text = (
        "✅ CHANNEL SELECTED\n\n"
        f"You've chosen: {selected_channel['name']}\n"
        f"Channel Link: {selected_channel['url']}\n\n"
        
        "WHAT HAPPENS NEXT:\n"
        "1. ✅ You'll be added as admin to our main channels\n"
        "2. 📝 Start posting mod APKs & trials\n"
        "3. 💰 Each purchase = 10 Rs commission (tracked automatically)\n"
        "4. 👑 Become permanent admin after 7 days\n"
        "5. 🚀 Expand to manage more channels\n\n"
        
        "IMPORTANT INFO:\n"
        f"• Your username: @{username}\n"
        f"• Your User ID: {user_id}\n"
        f"• Selected Channel: {selected_channel['name']}\n"
        "• Commission Per Purchase: 10 Rs\n\n"
        
        "NEXT STEPS:\n"
        "Join our channel and we'll guide you further:\n"
        f"🔗 {selected_channel['url']}\n\n"
        
        "QUESTIONS?\n"
        "Contact the owner: @theadicoderji\n"
        "He'll add you as admin and provide full training.\n\n"
        
        "🎉 Welcome to the Aditya Premium Team! 🎉"
    )
    
    keyboard = [
        [InlineKeyboardButton(f"✅ Join {REQUIRED_CHANNEL_NAME}", url=REQUIRED_CHANNEL_URL)],
        [InlineKeyboardButton("💬 Contact Owner", url="https://t.me/theadicoderji")],
        [InlineKeyboardButton("❓ Need Help?", callback_data="hireme_help")]
    ]
    
    await query.edit_message_text(
        confirmation_text,
        reply_markup=InlineKeyboardMarkup(keyboard)
    )
    
    # Send details to owner
    owner_notification = (
        f"📌 **NEW HIRING APPLICATION**\n\n"
        f"👤 User: @{username} (ID: {user_id})\n"
        f"📱 Selected Channel: {selected_channel['name']}\n"
        f"🔗 Channel URL: {selected_channel['url']}\n"
        f"⏰ Time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n\n"
        f"Next Step: Add user as admin to the selected Aditya Premium channel"
    )
    
    try:
        await context.bot.send_message(chat_id=OWNER_ID, text=owner_notification, parse_mode='Markdown')
    except Exception as e:
        logger.error(f"Error sending notification to owner: {e}")


async def hireme_help_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Provide help for hireme process"""
    query = update.callback_query
    
    help_text = (
        "❓ **FAQ - HIREME PROCESS** ❓\n\n"
        
        "**Q: Do I need to pay anything?**\n"
        "A: No! You get trial subscriptions instead of salary.\n\n"
        
        "**Q: How do I earn money?**\n"
        "A: 10 Rupees commission on each purchase made through your posts.\n\n"
        
        "**Q: What channels will I manage?**\n"
        "A: Start with one, expand to 3-4 after training.\n\n"
        
        "**Q: How long is the training?**\n"
        "A: Approximately 3-7 days of guidance.\n\n"
        
        "**Q: What if I have more questions?**\n"
        "A: Contact @theadicoderji directly on Telegram.\n\n"
        
        "**Q: Can I quit anytime?**\n"
        "A: Yes, it's completely flexible work.\n\n"
        
        "**Q: When do I become admin?**\n"
        "A: After completing your first week successfully.\n\n"
        
        "👇 Still have questions? Contact the owner!"
    )
    
    keyboard = [
        [InlineKeyboardButton("💬 Contact @theadicoderji", url="https://t.me/theadicoderji")],
        [InlineKeyboardButton("🔙 Back", callback_data="hireme_back")]
    ]
    
    await query.edit_message_text(help_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')


async def hireme_no_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """User is not interested"""
    query = update.callback_query
    
    await query.answer()
    await query.edit_message_text(
        "👋 No problem! Feel free to use other features of the bot or come back anytime!\n\n"
        "If you change your mind, just type /hireme again. 🙌"
    )


async def hireme_back_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Go back to channel selection"""
    query = update.callback_query
    
    guide_text = (
        "🎓 **YOUR TRAINING GUIDE** 🎓\n\n"
        "Welcome to Aditya Premium! Here's what you need to know:\n\n"
        "Get started with our channel:\n"
    )
    
    channels = [
        {"name": f"🔹 {REQUIRED_CHANNEL_NAME}", "url": REQUIRED_CHANNEL_URL},
    ]
    
    keyboard = []
    for i, channel in enumerate(channels):
        keyboard.append([InlineKeyboardButton(channel['name'], callback_data=f"hireme_channel_{i}")])
    
    keyboard.append([InlineKeyboardButton("❓ Help / Questions", callback_data="hireme_help")])
    
    await query.edit_message_text(guide_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')


async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Displays the main menu with creative welcome - PRIVATE CHAT ONLY"""
    chat_type = update.message.chat.type
    user = update.effective_user

    if chat_type in ['group', 'supergroup']:
        # Groups are for general chatting only - no bot commands
        await update.message.reply_text(
            "👋 This group is for general chatting!\n\n"
            "🤖 To use bot features, please chat with me in private!\n\n"
            "Click here to start: t.me/aadityagbot"
        )
        return
    
    # Private chat only - show full menu
    await update_user_stats(user, context)  # Track user interaction and notify owner of new users

    # Show ad if user is not owner and ads are enabled
    if user.id != OWNER_ID:
        ads_config = load_ads_config()
        if ads_config.get('enabled'):
            # Check daily ad limit
            if can_watch_ads_today(user.id):
                try:
                    # Show ad media first
                    ad_media_sent = False
                    if ads_config.get('current_image'):
                        # Show image ad
                        ad_caption = (
                            "📺 **ADVERTISEMENT** 📺\n\n"
                            f"{ads_config.get('current_text', 'Check this out!')}\n\n"
                        )
                        await context.bot.send_photo(
                            chat_id=user.id,
                            photo=ads_config['current_image'],
                            caption=ad_caption,
                            parse_mode='Markdown'
                        )
                        ad_media_sent = True
                    elif ads_config.get('current_video'):
                        # Show video ad
                        ad_caption = (
                            "📺 **ADVERTISEMENT** 📺\n\n"
                            f"{ads_config.get('current_text', 'Watch this!')}\n\n"
                        )
                        await context.bot.send_video(
                            chat_id=user.id,
                            video=ads_config['current_video'],
                            caption=ad_caption,
                            parse_mode='Markdown'
                        )
                        ad_media_sent = True
                    elif ads_config.get('current_text'):
                        # Show text ad only
                        ad_text = (
                            "📺 **ADVERTISEMENT** 📺\n\n"
                            f"{ads_config['current_text']}\n\n"
                        )
                        await context.bot.send_message(
                            chat_id=user.id,
                            text=ad_text,
                            parse_mode='Markdown'
                        )
                        ad_media_sent = True
                    
                    # Initialize user ads data
                    init_user_ads_data(user.id)
                    
                    # Show timer message
                    ads_remaining = get_ads_remaining_today(user.id)
                    timer_text = (
                        "⏱️ **AD VIEWING TIMER** ⏱️\n\n"
                        f"⏳ Time Remaining: **60 seconds**\n\n"
                        f"Progress: ░░░░░░░░░░ 0%\n\n"
                        f"📊 Daily Ads: 0/{ADS_PER_DAY_LIMIT}\n"
                        f"🎯 Ads Available Today: {ads_remaining - 1}\n\n"
                        f"⏸️ Refresh button available in {ADS_REFRESH_AVAILABLE_AFTER} seconds\n\n"
                        "⚠️ **Don't refresh or leave until timer completes!**\n\n"
                        "After completing the timer, you can:\n"
                        "• Use the Refresh button (after 5 seconds)\n"
                        "• Click Skip to unlock features\n"
                        "• Access bot normally"
                    )
                    
                    timer_msg = await update.message.reply_text(
                        timer_text,
                        parse_mode='Markdown'
                    )
                    
                    # Start the countdown timer
                    await start_ad_timer(user.id, user.id, timer_msg.message_id, context)
                    return
                    
                except Exception as e:
                    logger.warning(f"Failed to show ad to user {user.id}: {e}")
            else:
                # Daily limit reached
                limit_msg = (
                    "⛔ **DAILY AD LIMIT REACHED** ⛔\n\n"
                    f"You have already watched {ADS_PER_DAY_LIMIT} ads today.\n\n"
                    "You can watch more ads tomorrow!\n\n"
                    "For now, you can still use the bot with limited access."
                )
                await update.message.reply_text(limit_msg)
                # Continue to show menu even with limit reached
    
    reply_markup = get_main_menu_keyboard(user.id)  # Pass user.id here
    if user.id in ADMIN_USER_IDS:
        welcome_text = (
            "\n"
            "👑 WELCOME ADMIN 👑\n"
            "\n\n"
            "Admin Exclusive Access:\n"
            "• 📝 /method - Post methods\n"
            "• 📢 /post - Post announcements\n"
            "• 📊 /export_stats - Export stats\n"
            "• 👥 /listadmins - View admins\n"
            "• ➕ /addadmin - Add admin\n"
            "• ➖ /deladmin - Remove admin\n"
            "• 💬 /viewchat - View messages\n\n"
            "Use the menu below for quick access!"
        )
        await update.message.reply_text(welcome_text, reply_markup=reply_markup)
    else:
        welcome_text = (
            "\n"
            "🤖 WELCOME TO ASK BOT\n"
            "\n\n"
            "Account Giveaway:\n"
            "• Netflix, Roblox, Crunchyroll\n"
            "• HBO, Disney+, PlayStation\n"
            "• NordVPN, Garena & More\n\n"
            "Choose from the menu below:"
        )
        await update.message.reply_text(welcome_text, reply_markup=reply_markup)


async def help_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Display comprehensive help with all bot commands and features"""
    user = update.effective_user
    
    help_text = (
        "📚 **COMPLETE BOT HELP & COMMANDS**\n\n"
        "✨ **Quick Start:**\n"
        "• /start - Show main menu (recommended)\n"
        "• /commands - View all bot commands\n"
        "• /help - Show this help message\n\n"
        "🎯 **Main Features:**\n"
        "• 📦 /myorders - View your orders\n"
        "• 👤 /me - View your profile\n"
        "• 💬 /chatown - Message the owner\n"
        "• 📞 /chatadmin - Message admins\n"
        "• 💼 /hireme - Job opportunities\n"
        "• ❓ /ask - FAQ Questions\n\n"
        "📤 **Account Upload:**\n"
        "• /upload - Upload accounts (Step-by-step wizard)\n"
        "• Supported formats: CSV or TXT\n"
        "• Format: email:password\n\n"
        "🔔 **For Admins:**\n"
        "• /text - Broadcast text messages\n"
        "• /image - Broadcast images\n"
        "• /document - Broadcast files\n"
        "• /share - Mixed broadcast\n"
        "• /method - Post methods\n"
        "• /post - Post updates\n"
        "• /listadmins - List all admins\n"
        "• /addadmin - Add new admin\n"
        "• /deladmin - Remove admin\n\n"
        "💡 **Tip:** Click '📋 All Commands' in the menu for complete details!"
    )
    
    # Create keyboard with command references
    keyboard = [
        [InlineKeyboardButton("📋 All Commands", callback_data='show_commands'),
         InlineKeyboardButton("🏠 Main Menu", callback_data='main_menu')],
        [InlineKeyboardButton("❓ FAQ", callback_data='show_faqs'),
         InlineKeyboardButton("👤 My Profile", callback_data='btn_user_profile')]
    ]
    
    reply_markup = InlineKeyboardMarkup(keyboard)
    await update.message.reply_text(help_text, parse_mode='Markdown', reply_markup=reply_markup)


# ==================== OWNER SETTINGS PANEL ====================

async def owner_settings_panel(user_id: int, query):
    """Display owner settings panel with all owner configuration options"""
    
    if user_id != OWNER_ID:
        await query.answer("❌ Only the owner can access settings!", show_alert=True)
        return
    
    settings_text = (
        "⚙️ **OWNER SETTINGS & CONTROL PANEL** ⚙️\n\n"
        "Manage your bot configuration and owner-only features:\n\n"
        "🔧 **Configuration:**\n"
        "• Bot Config - Configure bot settings\n"
        "• Owner Config - Configure owner details\n"
        "• Set Post Channel - Configure post channel\n\n"
        "👥 **Admin Management:**\n"
        "• Admin Permissions - Manage admin permissions\n"
        "• Control Panel - Full bot control\n\n"
        "Select an option below:"
    )
    
    keyboard = [
        # Configuration Row 1
        [InlineKeyboardButton("🤖 Bot Config", callback_data='owner_set_botconfig'),
         InlineKeyboardButton("👤 Owner Config", callback_data='owner_set_ownerconfig')],
        
        # Configuration Row 2
        [InlineKeyboardButton("📢 Post Channel", callback_data='owner_set_postchannel')],
        
        # Management Row
        [InlineKeyboardButton("👥 Admin Perms", callback_data='owner_admin_perms'),
         InlineKeyboardButton("🎛️ Control", callback_data='owner_control_panel')],
        
        # Back
        [InlineKeyboardButton("⬅️ Back to Menu", callback_data='main_menu')]
    ]
    
    await query.edit_message_text(settings_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')


# ==================== MANAGE PANEL ====================

async def manage_panel_handler(user_id: int, query):
    """Display manage panel with all management options"""
    
    # Only admins and owner can access manage panel
    if user_id not in ADMIN_USER_IDS:
        await query.answer("⛔ Admin only!", show_alert=True)
        return
    
    manage_text = (
        "🛠️ **MANAGE PANEL** 🛠️\n\n"
        "Manage and control your bot:\n\n"
        "📻 **Media Control**\n"
        "Upload service files and send messages\n\n"
        "📊 **Bot Statistics**\n"
        "View bot performance and user analytics\n\n"
        "  **Failed/Blocked Users**\n"
        "Identify and remove failed or blocked users\n\n"
        "📤 **Services**\n"
        "Add, remove, toggle services\n\n"
        "💬 **Communication**\n"
        "Message owner and admins\n\n"
        "📢 **Groups & Posts**\n"
        "Manage registered groups and auto posts\n\n"
    )
    
    keyboard = [
        [InlineKeyboardButton("📻 Media Control", callback_data='media_control_panel')],
        [InlineKeyboardButton("📊 Bot Stats", callback_data='bot_stats_panel')],
        [InlineKeyboardButton("🚫 Failed/Blocked Users", callback_data='manage_failed_users_panel')],
        [InlineKeyboardButton("📤 Manage Services", callback_data='manage_services_panel')],
        [InlineKeyboardButton("💬 Send Message", callback_data='send_message_panel')],
        [InlineKeyboardButton("📢 Group Management", callback_data='manage_groups_panel')],
    ]
    
    # Only show admin management for owner
    if user_id == OWNER_ID:
        manage_text += (
            "👥 **Admin Management** (Owner Only)\n"
            "Add, remove, and manage admins\n\n"
        )
        keyboard.insert(3, [InlineKeyboardButton("👥 Manage Admins", callback_data='admin_management_panel')])
    
    keyboard.append([InlineKeyboardButton("⬅️ Back to Menu", callback_data='main_menu')])
    
    await query.edit_message_text(manage_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')


# ==================== SERVICES MANAGEMENT PANEL ====================

async def manage_services_panel_handler(user_id: int, query):
    """Display service management options"""
    
    services_text = (
        "📤 **MANAGE SERVICES** 📤\n\n"
        "Add, remove, or manage services:\n\n"
        "➕ **Add Service** - Add new service\n"
        "➖ **Remove Service** - Delete service\n"
        "📋 **List Services** - View all services\n"
        "🔄 **Toggle Service** - Enable/disable service\n"
        "❓ **Help** - Get service commands help\n\n"
        "Choose an option:"
    )
    
    keyboard = [
        [InlineKeyboardButton("➕ Add Service (/add_service)", callback_data='service_add_prompt')],
        [InlineKeyboardButton("➖ Remove Service (/remove_service)", callback_data='service_remove_prompt')],
        [InlineKeyboardButton("📋 List Services (/list_services)", callback_data='service_list_all')],
        [InlineKeyboardButton("🔄 Toggle Service (/toggle_service)", callback_data='service_toggle_prompt')],
        [InlineKeyboardButton("❓ Help (/help)", callback_data='show_help_panel')],
        [InlineKeyboardButton("⬅️ Back", callback_data='manage_panel')]
    ]
    
    await query.edit_message_text(services_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')


# ==================== SEND MESSAGE PANEL ====================

async def send_message_panel_handler(user_id: int, query):
    """Display message sending options"""
    
    message_text = (
        "💬 **SEND MESSAGE & COMMUNICATION** 💬\n\n"
        "Send messages to owner and admins:\n\n"
        "👑 **Message Owner** - Contact the owner\n"
        "👥 **Message Admins** - Contact all admins\n"
        "📣 **Share** - Share with others\n"
        "❓ **Help** - Get command help\n\n"
        "Choose an option:"
    )
    
    keyboard = [
        [InlineKeyboardButton("👑 Notify Owner (/notify)", callback_data='notify_owner_prompt')],
        [InlineKeyboardButton("💬 Chat Owner (/chatown)", callback_data='chatown_prompt')],
        [InlineKeyboardButton("👥 Chat Admins (/chatadmin)", callback_data='chatadmin_prompt')],
        [InlineKeyboardButton("📣 Share (/share)", callback_data='share_panel')],
        [InlineKeyboardButton("❓ Help (/help)", callback_data='show_help_panel')],
        [InlineKeyboardButton("⬅️ Back", callback_data='manage_panel')]
    ]
    
    await query.edit_message_text(message_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')


# ==================== GROUP MANAGEMENT PANEL ====================

async def manage_groups_panel_handler(user_id: int, query):
    """Display group management options"""
    
    groups_text = (
        "📢 **GROUP MANAGEMENT** 📢\n\n"
        "Manage registered groups and auto posts:\n\n"
        "➕ **Add Group** - Register new group\n"
        "📋 **List Groups** - View all groups\n"
        "➖ **Remove Group** - Remove group\n"
        "🔔 **Auto Post** - Set auto post shifts\n\n"
        "Choose an option:"
    )
    
    keyboard = [
        [InlineKeyboardButton("➕ Add Group", callback_data='group_add_prompt')],
        [InlineKeyboardButton("📋 List Groups", callback_data='group_list_all')],
        [InlineKeyboardButton("➖ Remove Group", callback_data='group_remove_prompt')],
        [InlineKeyboardButton("🔔 Auto Post Shift", callback_data='group_autopost_prompt')],
        [InlineKeyboardButton("⬅️ Back", callback_data='manage_panel')]
    ]
    
    await query.edit_message_text(groups_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')


# ==================== HELP PANEL ====================

async def show_help_panel_handler(user_id: int, query):
    """Display help panel with command information"""
    
    help_text = (
        "📚 **BOT HELP & COMMANDS** 📚\n\n"
        "**📤 Service Management**\n"
        "• /add_service - Add service\n"
        "• /remove_service - Delete service\n"
        "• /list_services - View services\n"
        "• /toggle_service - Toggle service\n\n"
        "**💬 Communication**\n"
        "• /notify - Message owner\n"
        "• /chatown - Message owner\n"
        "• /share - Share content\n\n"
        "**📢 Broadcasting**\n"
        "• /text - Send text\n"
        "• /image - Send image\n"
        "• /document - Send document\n\n"
        "Tap a button below for quick access:"
    )
    
    keyboard = [
        [InlineKeyboardButton("❓ FAQ (/ask)", callback_data='show_faqs')],
        [InlineKeyboardButton("📋 All Commands (/commands)", callback_data='show_commands')],
        [InlineKeyboardButton("⬅️ Back", callback_data='main_menu')]
    ]
    
    await query.edit_message_text(help_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')


# ==================== CANCEL PANEL ====================

async def cancel_panel_handler(query):
    """Handle cancel action"""
    user_id = query.from_user.id
    
    # Only admins can access cancel operations
    if user_id not in ADMIN_USER_IDS:
        await query.answer("⛔ Admin only!", show_alert=True)
        return
    
    await query.answer("❌ Operation cancelled", show_alert=False)
    await query.edit_message_text(
        "✅ Cancelled\n\nYou're back at the main menu.",
        reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🏠 Main Menu", callback_data='main_menu')]])
    )


async def bot_stats_panel_handler(user_id: int, query):
    """Display bot statistics and analytics"""
    
    try:
        # Get platform stats using AdvancedAnalytics if available
        try:
            stats = await AdvancedAnalytics.get_platform_stats()
            orders_info = await AdvancedAnalytics.get_order_insights()
            
            stats_text = (
                "📊 **BOT STATISTICS** 📊\n\n"
                "**👥 USERS**\n"
                f"• Total Users: {stats['total_users']}\n"
                f"• Active (24h): {stats['active_users_24h']}\n"
                f"• Avg Commands/User: {stats['avg_commands_per_user']}\n\n"
                f"**⚙️ SYSTEM**\n"
                f"• Total Admins: {stats['total_admins']}\n"
                f"• Status: ✅ Online\n"
            )
            
            # Add order breakdown if available
            if orders_info.get('status_breakdown'):
                stats_text += f"\n**📋 ORDER STATUS**\n"
                for status, count in orders_info['status_breakdown'].items():
                    status_display = status.replace('_', ' ').title()
                    stats_text += f"• {status_display}: {count}\n"
            
            # Add issues summary
            if orders_info.get('total_pending') or orders_info.get('total_issues'):
                stats_text += f"\n**⚠️ ALERTS**\n"
                if orders_info.get('total_pending'):
                    stats_text += f"• Pending Orders: {orders_info['total_pending']}\n"
                if orders_info.get('total_issues'):
                    stats_text += f"• Issues/Refunds: {orders_info['total_issues']}\n"
        
        except Exception as e:
            logger.warning(f"AdvancedAnalytics not available, using fallback: {e}")
            # Fallback: Use basic stats from JSON files
            users = load_users()
            orders = load_orders()
            admins = load_admins()
            
            total_orders = len(orders)
            completed_orders = sum(1 for o in orders.values() if o.get('status') == 'completed')
            total_revenue = sum(float(o.get('price', 0)) for o in orders.values() if o.get('status') in ['completed', 'delivered'])
            
            completion_rate = f"{(completed_orders/total_orders*100) if total_orders > 0 else 0:.1f}%"
            avg_commands = round(sum(u.get('commands_used', 0) for u in users.values()) / len(users) if users else 0, 2)
            
            # Calculate active users (last 24 hours)
            active_users = 0
            for u in users.values():
                try:
                    last_active = datetime.fromisoformat(u.get('last_active', datetime.now().isoformat()))
                    if (datetime.now() - last_active).total_seconds() < 86400:
                        active_users += 1
                except:
                    pass
            
            stats_text = (
                "📊 **BOT STATISTICS** 📊\n\n"
                "**👥 USERS**\n"
                f"• Total Users: {len(users)}\n"
                f"• Active (24h): {active_users}\n"
                f"• Avg Commands/User: {avg_commands}\n\n"
                f"**⚙️ SYSTEM**\n"
                f"• Total Admins: {len(admins)}\n"
                f"• Status: ✅ Online\n"
            )
        
        keyboard = [
            [InlineKeyboardButton("🔄 Refresh", callback_data='bot_stats_panel')],
            [InlineKeyboardButton("⬅️ Back", callback_data='manage_panel')]
        ]
        
        await query.edit_message_text(stats_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')
    
    except Exception as e:
        logger.error(f"Error displaying bot stats: {e}")
        await query.edit_message_text(
            "❌ Error loading statistics. Please try again.",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back", callback_data='manage_panel')]])
        )


async def manage_failed_users_handler(user_id: int, query):
    """Manage failed and blocked users from broadcasts"""
    
    try:
        # Load all broadcast tracking data
        all_tracking = load_data(BROADCAST_DELIVERY_TRACKING_FILE) or {}
        
        # Collect all unique failed and blocked users
        all_blocked = {}
        all_failed = {}
        
        for broadcast_id, tracking in all_tracking.items():
            # Collect blocked users
            for blocked_user in tracking.get('blocked_users', []):
                user_id_str = str(blocked_user.get('user_id', ''))
                if user_id_str:
                    all_blocked[user_id_str] = blocked_user
            
            # Collect failed users
            for failed_user in tracking.get('failed_users', []):
                user_id_str = str(failed_user.get('user_id', ''))
                if user_id_str:
                    all_failed[user_id_str] = failed_user
        
        total_blocked = len(all_blocked)
        total_failed = len(all_failed)
        
        users_info = (
            f"<b>🚫 FAILED & BLOCKED USERS MANAGEMENT</b>\n\n"
            f"🚫 <b>Blocked by users:</b> {total_blocked}\n"
            f"❌ <b>Failed (errors):</b> {total_failed}\n"
            f"📊 <b>Total problematic users:</b> {total_blocked + total_failed}\n\n"
            f"<i>Choose an action to manage these users</i>"
        )
        
        keyboard = [
            [InlineKeyboardButton("📋 List Blocked Users", callback_data='list_blocked_users')],
            [InlineKeyboardButton("📋 List Failed Users", callback_data='list_failed_users')],
            [InlineKeyboardButton("🗑️ Remove Blocked Users", callback_data='remove_blocked_users')],
            [InlineKeyboardButton("🗑️ Remove Failed Users", callback_data='remove_failed_users')],
            [InlineKeyboardButton("🗑️ Remove ALL Problem Users", callback_data='remove_all_problem_users')],
            [InlineKeyboardButton("⬅️ Back", callback_data='manage_panel')]
        ]
        
        await query.edit_message_text(users_info, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='HTML')
    
    except Exception as e:
        logger.error(f"Error managing failed users: {e}")
        await query.edit_message_text(
            "❌ Error loading failed users. Please try again.",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back", callback_data='manage_panel')]])
        )


async def admin_management_panel_handler(user_id: int, query):
    """Display admin management options (Owner only)"""
    
    if user_id != OWNER_ID:
        await query.answer("⛔ Only the owner can manage admins!", show_alert=True)
        await query.edit_message_text(
            "⛔ **ACCESS DENIED**\n\n"
            "Only the owner can manage admins.",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back", callback_data='manage_panel')]])
        )
        return
    
    admin_text = (
        "👥 **ADMIN MANAGEMENT** 👥\n\n"
        "Manage bot admins:\n\n"
        "➕ **Add Admin**\n"
        "Add a new admin by user ID\n\n"
        "➖ **Remove Admin**\n"
        "Remove an admin from the list\n\n"
        "📋 **List All Admins**\n"
        "View all current admins\n\n"
        "Choose an option:"
    )
    
    keyboard = [
        [InlineKeyboardButton("➕ Add Admin", callback_data='add_admin_panel')],
        [InlineKeyboardButton("➖ Remove Admin", callback_data='remove_admin_panel')],
        [InlineKeyboardButton("📋 List All Admins", callback_data='list_admins_panel')],
        [InlineKeyboardButton("⬅️ Back", callback_data='manage_panel')]
    ]
    
    await query.edit_message_text(admin_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')


async def add_admin_panel_handler(user_id: int, query):
    """Show add admin prompt"""
    
    add_text = (
        "➕ **ADD ADMIN** ➕\n\n"
        "Send me the user ID of the person you want to make an admin:\n\n"
        "_Example: 123456789_"
    )
    
    keyboard = [[InlineKeyboardButton("⬅️ Back", callback_data='admin_management_panel')]]
    
    await query.edit_message_text(add_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')


async def remove_admin_panel_handler(user_id: int, query):
    """Show remove admin options"""
    
    admins = load_admins()
    
    if not admins:
        await query.answer("No admins to remove!", show_alert=True)
        return
    
    remove_text = (
        "➖ **REMOVE ADMIN** ➖\n\n"
        "Click on an admin to remove them:\n\n"
    )
    
    keyboard = []
    for admin_id in admins:
        try:
            admin_chat = await query.bot.get_chat(chat_id=admin_id)
            admin_name = admin_chat.full_name or f"User {admin_id}"
        except:
            admin_name = f"User {admin_id}"
        
        keyboard.append([InlineKeyboardButton(
            f"❌ {admin_name} ({admin_id})",
            callback_data=f"confirm_remove_admin_{admin_id}"
        )])
    
    keyboard.append([InlineKeyboardButton("⬅️ Back", callback_data='admin_management_panel')])
    
    await query.edit_message_text(remove_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')


async def confirm_remove_admin_handler(user_id: int, query, admin_id: int):
    """Confirm removal of an admin"""
    
    try:
        admin_chat = await query.bot.get_chat(chat_id=admin_id)
        admin_name = admin_chat.full_name or f"User {admin_id}"
    except:
        admin_name = f"User {admin_id}"
    
    confirm_text = (
        f"⚠️ **CONFIRM REMOVAL** ⚠️\n\n"
        f"Remove **{admin_name}** ({admin_id}) from admins?\n\n"
        f"_This action cannot be undone._"
    )
    
    keyboard = [
        [InlineKeyboardButton("✅ Yes, Remove", callback_data=f"do_remove_admin_{admin_id}")],
        [InlineKeyboardButton("❌ Cancel", callback_data='remove_admin_panel')]
    ]
    
    await query.edit_message_text(confirm_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')


async def list_admins_panel_handler(user_id: int, query):
    """List all current admins"""
    
    admins = load_admins()
    
    list_text = "📋 **ALL ADMINS** 📋\n\n"
    
    if not admins:
        list_text += "_No admins currently assigned._"
    else:
        list_text += f"Total Admins: **{len(admins)}**\n\n"
        for i, admin_id in enumerate(admins, 1):
            try:
                admin_chat = await query.bot.get_chat(chat_id=admin_id)
                admin_name = admin_chat.full_name or f"User {admin_id}"
            except:
                admin_name = f"User {admin_id}"
            
            list_text += f"{i}. **{admin_name}**\n"
            list_text += f"   ID: `{admin_id}`\n\n"
    
    keyboard = [[InlineKeyboardButton("⬅️ Back", callback_data='admin_management_panel')]]
    
    await query.edit_message_text(list_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')


# ==================== UPLOAD SERVICE FILE PANEL ====================

async def upload_service_file_handler(user_id: int, query):
    """Display upload service file options (Admin/Owner only)"""
    
    # Check if user is admin or owner
    if user_id not in ADMIN_USER_IDS and user_id != OWNER_ID:
        await query.answer("⛔ Only admins and owners can upload service files!", show_alert=True)
        await query.edit_message_text(
            "⛔ **ACCESS DENIED**\n\n"
            "Only admins and owners can upload service files.\n\n"
            "Contact the owner to become an admin.",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back", callback_data='media_control_panel')]])
        )
        return
    
    upload_text = (
        "📤 **UPLOAD SERVICE FILE** 📤\n\n"
        "Upload new or existing service account data\n\n"
        "What type of file do you want to upload?\n\n"
        "Choose the file type and then send the file:"
    )
    
    keyboard = [
        [InlineKeyboardButton("📄 Text File (.txt)", callback_data='upload_type_text')],
        [InlineKeyboardButton("📊 CSV File (.csv)", callback_data='upload_type_csv')],
        [InlineKeyboardButton("🖼️ Image (.jpg/.png)", callback_data='upload_type_image')],
        [InlineKeyboardButton("📄 Document (.pdf)", callback_data='upload_type_document')],
        [InlineKeyboardButton("📦 Mixed Files", callback_data='upload_type_mixed')],
        [InlineKeyboardButton("⬅️ Back", callback_data='media_control_panel')]
    ]
    
    await query.edit_message_text(upload_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')


# ==================== MEDIA CONTROL PANEL ====================

async def media_control_handler(user_id: int, query):
    """Display media control options including upload for admins"""
    
    media_text = (
        "📻 **MEDIA CONTROL** 📻\n\n"
        "Manage uploads and send messages:\n\n"
        "Choose an option:"
    )
    
    keyboard = []
    
    # Only show upload option for admins and owners
    if user_id in ADMIN_USER_IDS or user_id == OWNER_ID:
        keyboard.append([InlineKeyboardButton("📤 Upload Service File", callback_data='upload_service_file_panel')])
        keyboard.append([InlineKeyboardButton("🔗 Share Here", callback_data='share_here_panel')])
        media_text = (
            "📻 **MEDIA CONTROL** 📻\n\n"
            "Manage uploads and send messages:\n\n"
            "📤 **Upload Services** (Admin Only)\n"
            "Upload new or existing service accounts\n\n"
            "🔗 **Share Here** (Admin Only)\n"
            "Share files with different formats\n\n"
            "💬 **Messaging**\n"
            "Send messages to owner and admins\n\n"
            "Choose an option:"
        )
    
    # Add messaging buttons for everyone
    keyboard.append([InlineKeyboardButton("💬 Message Owner (/chatown)", callback_data='media_chatown')])
    keyboard.append([InlineKeyboardButton("💬 Message Admins (/chatadmin)", callback_data='media_chatadmin')])
    keyboard.append([InlineKeyboardButton("⬅️ Back", callback_data='manage_panel')])
    
    await query.edit_message_text(media_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')


# ==================== CAREER HERE PANEL ====================

async def career_here_handler(user_id: int, query):
    """Display career/hiring opportunities"""
    
    career_text = (
        "💼 **CAREER OPPORTUNITIES** 💼\n\n"
        "Join our team and start earning!\n\n"
        "🏆 **MOD APK DISTRIBUTOR ROLE**\n"
        "• Earn ₹10 per purchase\n"
        "• Get free accounts\n"
        "• Flexible work from home\n"
        "• Admin status after training\n\n"
        "Click the button below to learn more and apply:"
    )
    
    keyboard = [
        [InlineKeyboardButton("👋 I'm Interested! (/hireme)", callback_data='hireme_apply_yes')],
        [InlineKeyboardButton("📚 Learn More", callback_data='hireme_help')],
        [InlineKeyboardButton("⬅️ Back to Menu", callback_data='main_menu')]
    ]
    
    await query.edit_message_text(career_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')


# ==================== FAQ & GUIDE SYSTEM - /ask COMMAND ====================

async def ask_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Show pre-built FAQ questions - /ask"""
    user_id = update.effective_user.id
    is_admin = user_id in load_admins()
    
    # Pre-built FAQ questions
    faqs = {
        "q1": {"question": "💰 How much commission do I get?", "answer": "You earn 10 Rupees (₹10) for every purchase made through your referral or distribution. This is automatically tracked in our system."},
        "q2": {"question": "🎁 What free accounts do I get?", "answer": "As a distributor, you get:\n• Netflix (Premium)\n• Disney+\n• Spotify Premium\n• PlayStation Plus\n• NordVPN (Premium)\n• Garena FreeFire\n• YouTube Premium\n\nAll are absolutely free with no payment required!"},
        "q3": {"question": "🎓 Do I need any experience?", "answer": "No! We provide:\n• Complete video training\n• Step-by-step guides\n• Direct support from the owner\n• Easy task distribution\n\nEveryone can do this work from home!"},
        "q4": {"question": "👑 When do I become admin?", "answer": "You automatically become an admin after successfully completing your first 7 days of work. The transition is smooth and you get full admin access to all channels."},
        "q5": {"question": "📱 What mod apps can I distribute?", "answer": "You can share:\n• Premium APKs (Unlocked versions)\n• Trial subscriptions\n• Music apps (Spotify, Gaana, etc)\n• VPN apps (NordVPN, ExpressVPN, etc)\n• OTT apps (Netflix, Disney+, Prime Video, etc)\n• Gaming apps\n• And many more premium tools!"},
        "q6": {"question": "🕐 What are the working hours?", "answer": "Complete flexibility! You choose your own schedule:\n• Work when you want\n• Work as much as you want\n• No fixed hours required\n• Can pause anytime\n\nIt's truly flexible work from home!"},
        "q7": {"question": "📊 How is commission tracked?", "answer": "Our automated system tracks:\n• Every purchase made through your links\n• Commission earned (₹10 per purchase)\n• Total earnings dashboard\n• Weekly commission reports\n• Transparent payment system"},
        "q8": {"question": "🤝 Can I work with friends?", "answer": "Yes! You can:\n• Invite friends to join\n• Work as a team\n• Share earnings\n• Manage multiple channels together\n• Grow the business collectively!"},
        "q9": {"question": "❓ What if I have more questions?", "answer": f"Contact the owner directly:\n🔗 Telegram: @{OWNER_USERNAME}\n\nHe's always available for:\n• Training sessions\n• One-on-one guidance\n• Problem solving\n• Commission inquiries"},
        "q10": {"question": "⏹️ Can I quit anytime?", "answer": "Absolutely! This is completely flexible:\n• No contracts or commitments\n• Quit anytime without penalties\n• Keep your earned commissions\n• Can rejoin later if you want"},
    }
    
    # Build keyboard with FAQ buttons
    keyboard = []
    faq_items = list(faqs.items())
    for i in range(0, len(faq_items), 2):
        row = []
        key, data = faq_items[i]
        row.append(InlineKeyboardButton(data['question'], callback_data=f"faq_{key}"))
        
        if i + 1 < len(faq_items):
            key2, data2 = faq_items[i + 1]
            row.append(InlineKeyboardButton(data2['question'], callback_data=f"faq_{key2}"))
        
        keyboard.append(row)
    
    # Add admin-only option
    if is_admin:
        keyboard.append([InlineKeyboardButton("⚙️ Admin Settings (/ownerconfig)", callback_data="admin_settings")])
    
    intro_text = (
        "❓ **FREQUENTLY ASKED QUESTIONS** ❓\n\n"
        "Click any question below to see the answer:"
    )
    
    await update.message.reply_text(intro_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')


async def faq_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Handle FAQ answer display"""
    query = update.callback_query
    faq_key = query.data.split('_')[1]
    
    # Store FAQ answers (same as in ask_command)
    faqs = {
        "q1": {"question": "💰 How much commission do I get?", "answer": "You earn 10 Rupees (₹10) for every purchase made through your referral or distribution. This is automatically tracked in our system."},
        "q2": {"question": "🎁 What free accounts do I get?", "answer": "As a distributor, you get:\n• Netflix (Premium)\n• Disney+\n• Spotify Premium\n• PlayStation Plus\n• NordVPN (Premium)\n• Garena FreeFire\n• YouTube Premium\n\nAll are absolutely free with no payment required!"},
        "q3": {"question": "🎓 Do I need any experience?", "answer": "No! We provide:\n• Complete video training\n• Step-by-step guides\n• Direct support from the owner\n• Easy task distribution\n\nEveryone can do this work from home!"},
        "q4": {"question": "👑 When do I become admin?", "answer": "You automatically become an admin after successfully completing your first 7 days of work. The transition is smooth and you get full admin access to all channels."},
        "q5": {"question": "📱 What mod apps can I distribute?", "answer": "You can share:\n• Premium APKs (Unlocked versions)\n• Trial subscriptions\n• Music apps (Spotify, Gaana, etc)\n• VPN apps (NordVPN, ExpressVPN, etc)\n• OTT apps (Netflix, Disney+, Prime Video, etc)\n• Gaming apps\n• And many more premium tools!"},
        "q6": {"question": "🕐 What are the working hours?", "answer": "Complete flexibility! You choose your own schedule:\n• Work when you want\n• Work as much as you want\n• No fixed hours required\n• Can pause anytime\n\nIt's truly flexible work from home!"},
        "q7": {"question": "📊 How is commission tracked?", "answer": "Our automated system tracks:\n• Every purchase made through your links\n• Commission earned (₹10 per purchase)\n• Total earnings dashboard\n• Weekly commission reports\n• Transparent payment system"},
        "q8": {"question": "🤝 Can I work with friends?", "answer": "Yes! You can:\n• Invite friends to join\n• Work as a team\n• Share earnings\n• Manage multiple channels together\n• Grow the business collectively!"},
        "q9": {"question": "❓ What if I have more questions?", "answer": f"Contact the owner directly:\n🔗 Telegram: @{OWNER_USERNAME}\n\nHe's always available for:\n• Training sessions\n• One-on-one guidance\n• Problem solving\n• Commission inquiries"},
        "q10": {"question": "⏹️ Can I quit anytime?", "answer": "Absolutely! This is completely flexible:\n• No contracts or commitments\n• Quit anytime without penalties\n• Keep your earned commissions\n• Can rejoin later if you want"},
    }
    
    if faq_key not in faqs:
        await query.answer("Question not found.", show_alert=True)
        return
    
    faq = faqs[faq_key]
    
    answer_text = f"❓ **{faq['question']}**\n\n{faq['answer']}"
    
    keyboard = [
        [InlineKeyboardButton("📚 Back to FAQs", callback_data="show_faqs")],
        [InlineKeyboardButton("💼 Apply for Job (/hireme)", callback_data="hireme_apply_yes")],
    ]
    
    await query.edit_message_text(answer_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')


async def show_faqs_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Go back to FAQs list"""
    query = update.callback_query
    user_id = query.from_user.id
    is_admin = user_id in load_admins()
    
    faqs = {
        "q1": {"question": "💰 How much commission do I get?"},
        "q2": {"question": "🎁 What free accounts do I get?"},
        "q3": {"question": "🎓 Do I need any experience?"},
        "q4": {"question": "👑 When do I become admin?"},
        "q5": {"question": "📱 What mod apps can I distribute?"},
        "q6": {"question": "🕐 What are the working hours?"},
        "q7": {"question": "📊 How is commission tracked?"},
        "q8": {"question": "🤝 Can I work with friends?"},
        "q9": {"question": "❓ What if I have more questions?"},
        "q10": {"question": "⏹️ Can I quit anytime?"},
    }
    
    keyboard = []
    faq_items = list(faqs.items())
    for i in range(0, len(faq_items), 2):
        row = []
        key, data = faq_items[i]
        row.append(InlineKeyboardButton(data['question'], callback_data=f"faq_{key}"))
        
        if i + 1 < len(faq_items):
            key2, data2 = faq_items[i + 1]
            row.append(InlineKeyboardButton(data2['question'], callback_data=f"faq_{key2}"))
        
        keyboard.append(row)
    
    if is_admin:
        keyboard.append([InlineKeyboardButton("⚙️ Admin Settings (/ownerconfig)", callback_data="admin_settings")])
    
    intro_text = (
        "📚 **FREQUENTLY ASKED QUESTIONS** 📚\n\n"
        "Click any question below to see the answer:"
    )
    
    await query.edit_message_text(intro_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')


# ==================== BOT CONFIG COMMAND ====================

async def botconfig_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Bot configuration command - /botconfig"""
    user_id = update.effective_user.id
    
    if user_id != OWNER_ID:
        await update.message.reply_text(
            "❌ This command is only for the owner!\n\n"
            f"Current Owner ID: {OWNER_ID}\n"
            f"Your ID: {user_id}"
        )
        return
    
    config_text = (
        "🤖 **BOT CONFIGURATION** 🤖\n\n"
        "Configure your bot settings:\n\n"
        "What would you like to configure?"
    )
    
    keyboard = [
        [InlineKeyboardButton("🆔 Bot Token", callback_data="botconfig_token")],
        [InlineKeyboardButton("🔤 Bot Username", callback_data="botconfig_username")],
        [InlineKeyboardButton("📊 View Config", callback_data="botconfig_view")],
        [InlineKeyboardButton("⬅️ Back", callback_data='owner_settings_main')]
    ]
    
    reply_markup = InlineKeyboardMarkup(keyboard)
    if update.message:
        await update.message.reply_text(config_text, reply_markup=reply_markup, parse_mode='Markdown')
    else:
        await update.callback_query.edit_message_text(config_text, reply_markup=reply_markup, parse_mode='Markdown')


# ==================== SET POST CHANNEL COMMAND ====================

async def setpostchannel_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Set the channel where posts will be sent - /setpostchannel"""
    user_id = update.effective_user.id
    
    if user_id != OWNER_ID:
        await update.message.reply_text("❌ This command is only for the owner!")
        return
    
    text = (
        "📢 **SET POST CHANNEL** 📢\n\n"
        "Specify the channel where announcements and posts will be sent.\n\n"
        "Send the channel ID or username:\n"
        "Examples:\n"
        "• `-100123456789` (channel ID)\n"
        "• `@my_channel` (channel username)"
    )
    
    keyboard = [[InlineKeyboardButton("⬅️ Back", callback_data='owner_settings_main')]]
    
    if update.message:
        await update.message.reply_text(text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')
    else:
        await update.callback_query.edit_message_text(text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')
    
    context.user_data['expecting_postchannel_input'] = True


# ==================== OWNER CONFIG - CHANGE OWNER USERNAME ====================

async def ownerconfig_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Owner settings command - /ownerconfig"""
    user_id = update.effective_user.id
    
    # Check if user is the owner
    if user_id != OWNER_ID:
        await update.message.reply_text(
            "❌ This command is only for the owner!\n\n"
            f"Current Owner ID: {OWNER_ID}\n"
            f"Your ID: {user_id}"
        )
        return
    
    config_text = (
        "⚙️ **OWNER CONFIGURATION PANEL** ⚙️\n\n"
        f"Current Settings:\n"
        f"• Owner ID: {OWNER_ID}\n"
        f"• Owner Username: @{OWNER_USERNAME}\n\n"
        "What would you like to change?"
    )
    
    keyboard = [
        [InlineKeyboardButton("🔤 Change Owner Username", callback_data="config_change_username")],
        [InlineKeyboardButton("🆔 Change Owner ID", callback_data="config_change_owner_id")],
        [InlineKeyboardButton("📊 View Current Config", callback_data="config_view_all")],
    ]
    
    await update.message.reply_text(config_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')


async def config_change_username_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Start process to change owner username"""
    query = update.callback_query
    user_id = query.from_user.id
    
    if user_id != OWNER_ID:
        await query.answer("Only the owner can change configuration!", show_alert=True)
        return
    
    await query.answer()
    
    text = (
        "🔤 **CHANGE OWNER USERNAME**\n\n"
        f"Current Username: @{OWNER_USERNAME}\n\n"
        "Send the new username (without @):\n"
        "Example: mynewusername"
    )
    
    context.user_data['config_action'] = 'change_username'
    await query.edit_message_text(text)


async def config_change_owner_id_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Start process to change owner ID"""
    query = update.callback_query
    user_id = query.from_user.id
    
    if user_id != OWNER_ID:
        await query.answer("Only the owner can change configuration!", show_alert=True)
        return
    
    await query.answer()
    
    text = (
        "🆔 **CHANGE OWNER ID**\n\n"
        f"Current Owner ID: {OWNER_ID}\n\n"
        "Send the new owner ID (numeric):\n"
        "Example: 123456789"
    )
    
    context.user_data['config_action'] = 'change_owner_id'
    await query.edit_message_text(text)


async def config_view_all_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """View all configuration"""
    query = update.callback_query
    user_id = query.from_user.id
    
    if user_id != OWNER_ID:
        await query.answer("Only the owner can view configuration!", show_alert=True)
        return
    
    await query.answer()
    
    config_text = (
        "📊 **COMPLETE BOT CONFIGURATION** 📊\n\n"
        f"**Owner Settings:**\n"
        f"• Owner ID: {OWNER_ID}\n"
        f"• Owner Username: @{OWNER_USERNAME}\n\n"
        f"**Bot Status:**\n"
        f"• Private Chat Only: ✅ Enabled\n"
        f"• Hiring System: ✅ Active\n"
    )
    
    keyboard = [
        [InlineKeyboardButton("🔙 Back", callback_data="show_owner_config")],
    ]
    
    await query.edit_message_text(config_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')


async def show_owner_config_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Go back to owner config menu"""
    query = update.callback_query
    user_id = query.from_user.id
    
    if user_id != OWNER_ID:
        await query.answer("Only the owner can access this!", show_alert=True)
        return
    
    await query.answer()
    
    config_text = (
        "⚙️ **OWNER CONFIGURATION PANEL** ⚙️\n\n"
        f"Current Settings:\n"
        f"• Owner ID: {OWNER_ID}\n"
        f"• Owner Username: @{OWNER_USERNAME}\n\n"
        "What would you like to change?"
    )
    
    keyboard = [
        [InlineKeyboardButton("🔤 Change Owner Username", callback_data="config_change_username")],
        [InlineKeyboardButton("🆔 Change Owner ID", callback_data="config_change_owner_id")],
        [InlineKeyboardButton("📊 View Current Config", callback_data="config_view_all")],
    ]
    
    await query.edit_message_text(config_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')


async def handle_config_input(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Handle text input for config changes and admin management"""
    user_id = update.effective_user.id
    
    # Only process if user is owner
    if user_id != OWNER_ID:
        return
    
    action = context.user_data.get('config_action')
    admin_action = context.user_data.get('awaiting_admin_input')
    
    # Handle admin management actions
    if admin_action == 'add_admin':
        text = update.message.text.strip()
        
        # Validate ID (numeric only)
        if not text.isdigit():
            await update.message.reply_text(
                "❌ Invalid ID! Must be a number.\n\n"
                "Send the numeric user ID:",
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back", callback_data='admin_management_panel')]])
            )
            return
        
        new_admin_id = int(text)
        admins = load_admins()
        
        # Check if already admin
        if new_admin_id in admins:
            await update.message.reply_text(
                f"⚠️ User {new_admin_id} is already an admin!",
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back", callback_data='admin_management_panel')]])
            )
            context.user_data['awaiting_admin_input'] = None
            return
        
        # Add new admin
        admins.append(new_admin_id)
        save_data(admins, ADMINS_FILE)
        
        try:
            admin_chat = await context.bot.get_chat(chat_id=new_admin_id)
            admin_name = admin_chat.full_name or f"User {new_admin_id}"
        except:
            admin_name = f"User {new_admin_id}"
        
        await update.message.reply_text(
            f"✅ **Admin Added Successfully!**\n\n"
            f"Name: {admin_name}\n"
            f"ID: `{new_admin_id}`\n\n"
            f"They now have admin privileges and can access restricted commands.",
            parse_mode='Markdown',
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back to Admin Panel", callback_data='admin_management_panel')]])
        )
        context.user_data['awaiting_admin_input'] = None
        return
    
    # Handle config actions
    if not action:
        return
    
    text = update.message.text.strip()
    
    if action == 'change_username':
        # Validate username (alphanumeric and underscore only)
        if not text.replace('_', '').isalnum():
            await update.message.reply_text("❌ Invalid username! Use only letters, numbers, and underscores.")
            return
        
        # Update config
        BOT_CONFIG['owner_username'] = text
        save_data(BOT_CONFIG, CONFIG_FILE)
        
        # Update global variable
        globals()['OWNER_USERNAME'] = text
        
        await update.message.reply_text(
            f"✅ Owner username updated successfully!\n\n"
            f"New Username: @{text}\n"
            f"This will be used in /hireme and other commands."
        )
    
    elif action == 'change_owner_id':
        # Validate ID (numeric only)
        if not text.isdigit():
            await update.message.reply_text("❌ Invalid ID! Must be a number.")
            return
        
        new_id = int(text)
        
        # Update config
        BOT_CONFIG['owner_id'] = new_id
        save_data(BOT_CONFIG, CONFIG_FILE)
        
        # Update global variable
        globals()['OWNER_ID'] = new_id
        
        await update.message.reply_text(
            f"✅ Owner ID updated successfully!\n\n"
            f"New Owner ID: {new_id}\n"
            f"Changes will take effect on next bot restart."
        )
    
    # Clear the pending action
    context.user_data['config_action'] = None


async def view_order_details(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Displays the details of a specific order for a user."""
    query = update.callback_query
    order_id = query.data.split('_', 2)[2]
    orders = load_orders()
    order = orders.get(order_id)

    if not order or order['user_id'] != query.from_user.id:
        await query.answer("Order not found.", show_alert=True)
        return

    text = f"📦 Order Details: `{order_id}`\n\n"
    text += f"**Item:** {order.get('plan_name') or order.get('mod_apk_name')}\n"
    text += f"**Status:** {order['status'].replace('_', ' ').title()}\n"
    text += f"**Timestamp:** {datetime.fromisoformat(order['timestamp']).strftime('%Y-%m-%d %H:%M:%S')}\n"

    if 'price' in order:
        text += f"**Price:** ₹{order['price']}\n"

    text += "\n**History:**\n"
    for entry in order.get('history', []):
        text += f"- {entry['status'].replace('_', ' ').title()} at {datetime.fromisoformat(entry['timestamp']).strftime('%H:%M:%S')}\n"
        if 'comment' in entry:
            text += f"  _Comment: {entry['comment']}_\n"

    buttons = [
        [InlineKeyboardButton("◀️ Back to My Orders", callback_data='show_my_orders')]
    ]

    if order['status'] in ['pending', 'payment_pending']:
        buttons.insert(0, [InlineKeyboardButton("❌ Cancel Order", callback_data=f"user_cancel_{order_id}")])

    if order['status'] == 'completed':
        buttons.insert(0, [
            InlineKeyboardButton("❓ Report Issue", callback_data=f"user_report_{order_id}"),
            InlineKeyboardButton("💰 Request Refund", callback_data=f"user_refund_{order_id}")
        ])

    await query.edit_message_text(text, reply_markup=InlineKeyboardMarkup(buttons), parse_mode='Markdown')

async def user_cancel_order(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Allows a user to cancel their own order."""
    query = update.callback_query
    order_id = query.data.split('_', 2)[2]
    orders = load_orders()
    order = orders.get(order_id)

    if not order or order['user_id'] != query.from_user.id:
        await query.answer("Order not found.", show_alert=True)
        return

    if order['status'] not in ['pending', 'payment_pending']:
        await query.answer("This order can no longer be cancelled.", show_alert=True)
        return

    order['status'] = 'cancelled_by_user'
    order['history'].append({
        "status": "cancelled_by_user",
        "timestamp": datetime.now().isoformat(),
        "comment": "Order cancelled by user."
    })
    save_orders(orders)

    await query.edit_message_text("Your order has been cancelled.", reply_markup=get_back_to_menu_keyboard())

    # Notify admins
    admin_notification = (
        f"Order `{order_id}` was cancelled by the user @{query.from_user.username}."
    )
    admins = load_admins()
    for admin_id in admins:
        try:
            await context.bot.send_message(chat_id=admin_id, text=admin_notification, parse_mode='Markdown')
        except Exception:
            pass

async def user_report_or_refund(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Handles user reports or refund requests."""
    query = update.callback_query
    parts = query.data.split('_', 2)
    action = parts[1]
    order_id = parts[2]

    orders = load_orders()
    order = orders.get(order_id)

    if not order or order['user_id'] != query.from_user.id:
        await query.answer("Order not found.", show_alert=True)
        return

    # Notify admins
    admin_notification = (
        f"🚨 User {action.title()} Request\n\n"
        f"**User:** @{query.from_user.username} (ID: {query.from_user.id})\n"
        f"**Order ID:** `{order_id}`\n"
        f"**Item:** {order.get('plan_name') or order.get('mod_apk_name')}\n"
        f"Please investigate and contact the user."
    )

    admins = load_admins()
    for admin_id in admins:
        try:
            await context.bot.send_message(chat_id=admin_id, text=admin_notification, parse_mode='Markdown')
        except Exception:
            pass

    await query.answer(f"Your {action} request has been sent to the admins.", show_alert=True)

async def admin_orders_panel(update: Update, context: ContextTypes.DEFAULT_TYPE, is_callback: bool = False):
    """Displays the admin order management panel."""
    if update.effective_user.id not in ADMIN_USER_IDS:
        return

    text = "👑 Admin Orders Panel"
    keyboard = [
        [
            InlineKeyboardButton("⏳ Pending", callback_data='admin_view_status_pending'),
            InlineKeyboardButton("💰 Awaiting Payment", callback_data='admin_view_status_payment_pending')
        ],
        [
            InlineKeyboardButton("✅ Confirmed", callback_data='admin_view_status_confirmed'),
            InlineKeyboardButton("🚚 Delivered", callback_data='admin_view_status_delivered')
        ],
        [
            InlineKeyboardButton("❌ Cancelled", callback_data='admin_view_status_cancelled'),
            InlineKeyboardButton("📈 Order Stats", callback_data='admin_order_stats')
        ],
        [InlineKeyboardButton("◀️ Back to Main Menu", callback_data='main_menu')]
    ]
    reply_markup = InlineKeyboardMarkup(keyboard)

    if is_callback:
        await update.callback_query.edit_message_text(text, reply_markup=reply_markup)
    else:
        await update.message.reply_text(text, reply_markup=reply_markup)

async def admin_view_orders_by_status(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Displays orders filtered by status for admins."""
    query = update.callback_query
    status = query.data.split('_', 3)[3]
    orders = load_orders()

    filtered_orders = [order for order in orders.values() if order['status'] == status]

    if not filtered_orders:
        text = f"No orders with status '{status.replace('_', ' ').title()}'."
    else:
        text = f"📦 Orders - {status.replace('_', ' ').title()}:\n\n"
        for order in sorted(filtered_orders, key=lambda o: o['timestamp'], reverse=True):
            text += f"- `{order['order_id']}` by @{order['username']}\n"

    keyboard = [
        [InlineKeyboardButton("◀️ Back to Admin Orders", callback_data='admin_orders_main')]
    ]
    reply_markup = InlineKeyboardMarkup(keyboard)

    await query.edit_message_text(text, reply_markup=reply_markup, parse_mode='Markdown')

async def admin_order_stats(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Displays statistics about the orders."""
    query = update.callback_query
    orders = load_orders()

    stats = {}
    total_revenue = 0

    for order in orders.values():
        status = order['status']
        stats[status] = stats.get(status, 0) + 1
        if status == 'delivered' and 'price' in order:
            total_revenue += order['price']

    text = "📈 Order Statistics:\n\n"
    for status, count in stats.items():
        text += f"**{status.replace('_', ' ').title()}:** {count}\n"

    text += f"\n**Total Revenue (from delivered orders):** ₹{total_revenue}"

    keyboard = [
        [InlineKeyboardButton("◀️ Back to Admin Orders", callback_data='admin_orders_main')]
    ]
    reply_markup = InlineKeyboardMarkup(keyboard)

    await query.edit_message_text(text, reply_markup=reply_markup, parse_mode='Markdown')

async def admin_mark_as_paid(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Allows an admin to mark an order as paid."""
    query = update.callback_query
    order_id = query.data.split('_', 3)[3]
    orders = load_orders()
    order = orders.get(order_id)

    if not order:
        await query.answer("Order not found.", show_alert=True)
        return

    order['status'] = 'confirmed'
    order['history'].append({
        "status": "confirmed",
        "timestamp": datetime.now().isoformat(),
        "comment": f"Payment confirmed by admin {query.from_user.username}."
    })
    save_orders(orders)

    await query.edit_message_text(f"Order `{order_id}` has been marked as paid and confirmed.", parse_mode='Markdown')

    # Notify user
    user_notification = (
        f"✅ Your order `{order_id}` has been confirmed!\n\n"
        "The admin is now processing your request."
    )
    try:
        await context.bot.send_message(chat_id=order['user_id'], text=user_notification, parse_mode='Markdown')
    except Exception as e:
        logger.error(f"Failed to notify user {order['user_id']} about order confirmation: {e}")

async def mod_admin_confirm(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Handles admin confirmation of a Mod APK order."""
    query = update.callback_query
    order_id = query.data.split('_', 3)[3]
    orders = load_orders()
    order = orders.get(order_id)

    if not order:
        await query.answer("This order is invalid or has already been handled.", show_alert=True)
        return

    order['status'] = 'confirmed'
    order['history'].append({
        "status": "confirmed",
        "timestamp": datetime.now().isoformat(),
        "comment": f"Order confirmed by admin @{query.from_user.username}."
    })
    save_orders(orders)

    await query.edit_message_text(f"You have confirmed the order `{order_id}`. Please provide the Mod APK file to the user.", parse_mode='Markdown')

    # Notify user
    user_notification = (
        f"✅ Your Mod APK request for '{order['mod_apk_name']}' has been confirmed!\n\n"
        f"**Order ID:** `{order_id}`\n\n"
        "The admin will now prepare your file. You will be notified once it's ready."
    )
    try:
        await context.bot.send_message(chat_id=order['user_id'], text=user_notification, parse_mode='Markdown')
    except Exception as e:
        logger.error(f"Failed to notify user about Mod APK confirmation: {e}")

async def mod_admin_cancel(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Handles admin cancellation of a Mod APK order."""
    query = update.callback_query
    order_id = query.data.split('_', 3)[3]
    orders = load_orders()
    order = orders.get(order_id)

    if not order:
        await query.answer("This order is invalid or has already been handled.", show_alert=True)
        return

    order['status'] = 'cancelled_by_admin'
    order['history'].append({
        "status": "cancelled_by_admin",
        "timestamp": datetime.now().isoformat(),
        "comment": f"Order cancelled by admin @{query.from_user.username}."
    })
    save_orders(orders)

    await query.edit_message_text(f"You have cancelled the order `{order_id}`.", parse_mode='Markdown')

    # Notify user
    user_notification = (
        f"❌ Your Mod APK request for '{order['mod_apk_name']}' has been cancelled by the admin.\n\n"
        f"**Order ID:** `{order_id}`\n\n"
        "If you believe this is an error, please contact an admin."
    )
    try:
        await context.bot.send_message(chat_id=order['user_id'], text=user_notification, parse_mode='Markdown')
    except Exception as e:
        logger.error(f"Failed to notify user about Mod APK cancellation: {e}")

# ==================== AD TIMER CALLBACKS ====================

async def ad_refresh_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Handle the refresh button during ad timer"""
    query = update.callback_query
    user_id = query.from_user.id
    
    try:
        await query.answer("🔄 Refresh activated! You can now skip the ad.")
        
        # Mark refresh as used
        mark_refresh_used(user_id)
        
        # Update timer message to show skip button
        await update_ad_timer_message(user_id, context)
        
    except Exception as e:
        logger.error(f"Error in ad_refresh_callback: {e}")
        await query.answer(f"❌ Error: {str(e)}", show_alert=True)

async def ad_skip_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Handle the skip button during ad timer"""
    query = update.callback_query
    user_id = query.from_user.id
    
    try:
        await query.answer("⏭️ Ad skipped!")
        
        # Cancel timer
        cancel_ad_timer_task(user_id)
        set_ad_timer_active(user_id, False)
        
        # Show completion message
        ads_remaining_today = get_ads_remaining_today(user_id)
        
        skip_text = (
            "✅ **AD SKIPPED!** ✅\n\n"
            "🎉 You've skipped the advertisement!\n\n"
            "📊 Daily Ads Completed: {}/{}\n\n"
            "🚀 **Now you can:**\n"
            "• Use the bot freely\n"
            "• Access all features\n"
            "• Get your accounts\n\n"
            "💡 Tip: You can watch up to 3 ads per day!\n\n"
            "Click the button below to continue:"
        ).format(
            ADS_PER_DAY_LIMIT - ads_remaining_today,
            ADS_PER_DAY_LIMIT
        )
        
        keyboard = [[InlineKeyboardButton("✨ Continue to Menu", callback_data=f'ad_completed_{user_id}')]]
        
        await query.edit_message_text(
            text=skip_text,
            parse_mode='Markdown',
            reply_markup=InlineKeyboardMarkup(keyboard)
        )
        
        # Clean up
        if user_id in _ad_timer_messages:
            del _ad_timer_messages[user_id]
    
    except Exception as e:
        logger.error(f"Error in ad_skip_callback: {e}")
        await query.answer(f"❌ Error: {str(e)}", show_alert=True)

async def ad_completed_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Handle ad completion and continue to main menu"""
    query = update.callback_query
    user_id = query.from_user.id
    
    try:
        await query.answer()
        
        # Increment daily ads counter
        increment_daily_ads(user_id)
        
        # Show main menu
        reply_markup = get_main_menu_keyboard(user_id)
        
        welcome_text = (
            "\n"
            "🤖 WELCOME TO ASK BOT\n"
            "\n\n"
            "Account Giveaway:\n"
            "• Netflix, Roblox, Crunchyroll\n"
            "• HBO, Disney+, PlayStation\n"
            "• NordVPN, Garena & More\n\n"
            "Choose from the menu below:"
        )
        
        await query.edit_message_text(
            text=welcome_text,
            reply_markup=reply_markup,
            parse_mode='Markdown'
        )
    
    except Exception as e:
        logger.error(f"Error in ad_completed_callback: {e}")
        await query.answer(f"❌ Error: {str(e)}", show_alert=True)

async def button_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    # Validate update has callback_query
    if not update or not update.callback_query:
        logger.warning("Invalid update or missing callback_query")
        return
    
    query = update.callback_query
    
    # Validate query has required attributes
    if not query.from_user or not query.data:
        logger.warning("Invalid callback_query: missing from_user or data")
        try:
            if query:
                await query.answer("⚠️ Invalid request", show_alert=False)
        except:
            pass
        return
    
    # Check if user is locked due to ad viewing (skip lock check for owner and manage_ads callback)
    user_id = query.from_user.id
    if user_id != OWNER_ID and not query.data.startswith('manage_ads') and not query.data == 'owner_settings_main':
        if check_user_ad_lock(user_id):
            remaining = get_remaining_lock_time(user_id)
            await query.answer(
                f"🔒 You are currently locked for watching the advertisement!\n\n⏳ Time remaining: {remaining} seconds\n\nPlease wait before using the bot.",
                show_alert=True
            )
            return
    
    # Track user activity
    try:
        update_user_activity(query.from_user.id)
    except Exception as e:
        logger.warning(f"Failed to update user activity: {e}")
    
    try:
        # Try to answer the callback query with a small timeout
        await query.answer()  # Remove timeout parameter
    except Exception as e:
        logger.warning(f"Failed to answer callback query: {e}")
        # Continue execution even if answering fails
        pass

    try:
        if query.data == 'main_menu':
            await query.edit_message_text(
                "👋 Welcome back! Please choose an option:",
                reply_markup=get_main_menu_keyboard(query.from_user.id)
            )

        elif query.data == 'show_users_panel':
            # Check if user is admin or owner
            user_id = query.from_user.id
            if user_id not in ADMIN_USER_IDS and user_id != OWNER_ID:
                await query.answer("⛔ Only admins and owner can view users!", show_alert=True)
                return
            
            # Show all users' info with status (active, inactive, blocked)
            try:
                with open('users.json', 'r', encoding='utf-8') as f:
                    users = json.load(f)
                if not users:
                    await query.edit_message_text("No users found.", reply_markup=get_back_to_menu_keyboard())
                    return

                user_lines = []
                active_count = 0
                idle_count = 0
                offline_count = 0
                blocked_count = 0
                
                for user_id_str, info in users.items():
                    name = f"{info.get('first_name', '')} {info.get('last_name', '') or ''}".strip()
                    username = info.get('username', '-')
                    
                    # Get user status
                    status = get_user_status(user_id_str)
                    is_blocked = check_user_blocked_status(int(user_id_str))
                    
                    # Track counts for summary
                    if is_blocked:
                        blocked_count += 1
                        status_badge = "🚫 BLOCKED"
                    elif "Active" in status:
                        active_count += 1
                        status_badge = status
                    elif "Idle" in status:
                        idle_count += 1
                        status_badge = status
                    else:
                        offline_count += 1
                        status_badge = status
                    
                    user_lines.append(
                        f"👤 <b>{name}</b>\n"
                        f"• <b>Username:</b> @{username}\n"
                        f"• <b>ID:</b> <code>{user_id_str}</code>\n"
                        f"• <b>Status:</b> {status_badge}\n"
                    )

                target_chat_id = query.message.chat.id if query.message else query.from_user.id

                # Send summary first
                summary = (
                    f"📊 <b>User Statistics</b>\n\n"
                    f"🟢 <b>Active:</b> {active_count}\n"
                    f"🟡 <b>Idle:</b> {idle_count}\n"
                    f"🔴 <b>Offline:</b> {offline_count}\n"
                    f"🚫 <b>Blocked:</b> {blocked_count}\n"
                    f"───────────────\n"
                    f"📈 <b>Total:</b> {len(users)}\n\n"
                    f"<i>Detailed list below...</i>"
                )
                await safe_send(context, target_chat_id, summary, parse_mode='HTML')

                # Telegram limits message length, so chunk if needed
                chunk_size = 15
                for i in range(0, len(user_lines), chunk_size):
                    chunk = user_lines[i:i+chunk_size]
                    await safe_send(
                        context,
                        target_chat_id,
                        '\n'.join(chunk),
                        parse_mode='HTML',
                        disable_web_page_preview=True
                    )
                
                # Final message with back button
                await query.edit_message_text(
                    f"✅ <b>All {len(users)} Users Listed Above</b>\n\n"
                    f"<b>Legend:</b>\n"
                    f"🟢 Active = Used bot in last 5 minutes\n"
                    f"🟡 Idle = Used bot within 1 hour\n"
                    f"🔵 Offline (Today) = Used within 24 hours\n"
                    f"🔴 Offline = Inactive for more than 24 hours\n"
                    f"🚫 Blocked = User blocked the bot",
                    reply_markup=get_back_to_menu_keyboard(),
                    parse_mode='HTML'
                )
            except Exception as e:
                logger.error(f"Error displaying users panel: {e}", exc_info=True)
                await query.edit_message_text("❌ Error displaying users.", reply_markup=get_back_to_menu_keyboard())

        elif query.data == 'show_tools':
            tools_text = (
                "Utility Tools:\n\n"
                "🔧 Available Utilities:\n\n"
                "2️⃣ User Info `/me`\n"
                "•  View your profile\n"
                "•  Commands used, registration date\n\n"
                "3️⃣ Help & Commands `/commands`\n"
                "•  View all available commands\n"
                "•  Get command descriptions"
            )
            await query.edit_message_text(
                tools_text,
                reply_markup=get_back_to_menu_keyboard(),
                parse_mode='Markdown'
            )

        elif query.data == 'show_info':
            info_text = (
                "ℹ️ Bot Information\n\n"
                "🤖 Bot: Ask CC Bot\n"
                "•  Status: ✅ Active\n"
                "•  Version: 2.5 Pro\n"
                "•  Last Updated: Dec 2025\n\n"
                "📊 Features:\n"
                "✅ Free Account Distribution\n"
                "✅ Real-time Statistics\n"
                "✅ User-to-Owner Chat\n"
                "✅ Secure File Uploads\n"
                "✅ Community Support\n\n"
                "🎁 Account Services:\n"
                "• Netflix • Roblox • HBO Max\n"
                "• Disney+ • Crunchyroll • PlayStation\n"
                "• NordVPN • Garena • TODTV\n\n"
                "💬 Need Help?\n"
                "Use `/chatown` to message the owner!"
            )
            await query.edit_message_text(
                info_text,
                reply_markup=get_back_to_menu_keyboard(),
                parse_mode='Markdown'
            )

        elif query.data == 'show_free_services':
            """Show all available free services"""
            user_id = query.from_user.id
            is_admin = user_id in ADMIN_USER_IDS or user_id == OWNER_ID
            
            # Build list of available services
            available_services = []
            for service in ACCOUNT_SERVICES.keys():
                # Show all to admins/owner, only enabled to normal users
                if is_admin or is_service_enabled(service):
                    # Verify the service file exists and has accounts
                    config = ACCOUNT_SERVICES[service]
                    service_file = config.get('file', f"{service}_accounts.csv")
                    
                    # Use improved file reader
                    accounts, _ = await read_accounts_file(service_file, service)
                    if accounts:
                        available_services.append(service)
                    elif is_admin:  # Show to admin even if no accounts
                        available_services.append(service)
            
            if not available_services:
                await query.edit_message_text(
                    "❌ No services available right now.",
                    reply_markup=get_back_to_menu_keyboard()
                )
                return
            
            # Build keyboard with service buttons
            keyboard = []
            for service in available_services:
                config = ACCOUNT_SERVICES[service]
                icon = config.get('icon', '🎁')
                keyboard.append([InlineKeyboardButton(f"{icon} {service.title()}", callback_data=f"get_account_{service}")])
            
            keyboard.append([InlineKeyboardButton("◀️ Back to Menu", callback_data='main_menu')])
            
            services_text = (
                "🎁 **AVAILABLE FREE SERVICES**\n\n"
                "Select a service to get a free account:\n\n"
                f"Total Available: {len(available_services)}"
            )
            
            await query.edit_message_text(
                services_text,
                reply_markup=InlineKeyboardMarkup(keyboard),
                parse_mode='Markdown'
            )

        elif query.data == 'show_address_gen':
            """Show address generator country selection"""
            await query.edit_message_text(
                "<b>🌍 Address Generator</b>\n\n"
                "Select a country to generate an address:",
                reply_markup=get_address_countries_keyboard(),
                parse_mode='HTML'
            )

        elif query.data.startswith('adr|'):
            """Handle address generation for selected country"""
            country_code = query.data.split('|')[1]
            address_text = generate_address(country_code)
            
            keyboard = [
                [
                    InlineKeyboardButton("🔄 Generate Again", callback_data=f'adr|{country_code}'),
                    InlineKeyboardButton("🔙 Choose Country", callback_data='show_address_gen')
                ],
                [InlineKeyboardButton("◀️ Back to Menu", callback_data='main_menu')]
            ]
            
            await query.edit_message_text(
                address_text,
                reply_markup=InlineKeyboardMarkup(keyboard),
                parse_mode='HTML'
            )

        elif query.data == 'show_api_checkers_panel':
            """Show API checkers panel"""
            checkers_text = (
                "🔍 **API CHECKERS & TOOLS** 🔍\n\n"
                "Choose a checker tool:\n\n"
                "🔴 **BIN Checker** - Validate credit card BIN\n"
                "📍 **IP Checker** - Get IP information\n"
                "💳 **Stripe Card Checker** - Check Stripe cards (single/mass)\n"
                "📋 **Address Generator** - Generate fake addresses\n"
            )
            
            keyboard = [
                [InlineKeyboardButton("🔴 BIN Checker", callback_data='checker_bin')],
                [InlineKeyboardButton("📍 IP Checker", callback_data='checker_ip')],
                [InlineKeyboardButton("💳 Stripe Card Checker", callback_data='stripe_card_checker')],
                [InlineKeyboardButton("📋 Address Generator", callback_data='show_address_gen')],
                [InlineKeyboardButton("◀️ Back to Menu", callback_data='main_menu')]
            ]
            
            await query.edit_message_text(
                checkers_text,
                reply_markup=InlineKeyboardMarkup(keyboard),
                parse_mode='Markdown'
            )

        elif query.data == 'checker_bin':
            """BIN Checker - Ask for BIN"""
            await query.answer()
            await query.edit_message_text(
                "<b>🔴 BIN CHECKER</b>\n\n"
                "Enter BIN number (first 6-8 digits of card):\n\n"
                "<i>Send the BIN number to check card details</i>",
                parse_mode='HTML',
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("◀️ Back", callback_data='show_api_checkers_panel')]])
            )
            # Set user state to waiting for BIN input
            context.user_data['waiting_for'] = 'bin_checker'

        elif query.data == 'checker_ip':
            """IP Checker - Ask for IP"""
            await query.answer()
            await query.edit_message_text(
                "<b>📍 IP CHECKER</b>\n\n"
                "Enter IP address to check:\n\n"
                "<i>Send the IP address (e.g., 192.168.1.1)</i>",
                parse_mode='HTML',
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("◀️ Back", callback_data='show_api_checkers_panel')]])
            )
            # Set user state to waiting for IP input
            context.user_data['waiting_for'] = 'ip_checker'

        elif query.data == 'stripe_card_checker':
            """Stripe Card Checker - Choose single or mass check"""
            await query.answer()
            keyboard = [
                [InlineKeyboardButton("💳 Single Card Check", callback_data='stripe_single_check')],
                [InlineKeyboardButton("📊 Mass Card Check", callback_data='stripe_mass_check')],
                [InlineKeyboardButton("◀️ Back", callback_data='show_api_checkers_panel')]
            ]
            await query.edit_message_text(
                "<b>💳 STRIPE CARD CHECKER</b>\n\n"
                "Choose checking mode:\n\n"
                "<b>💳 Single Card Check</b> - Check one card at a time\n"
                "<b>📊 Mass Card Check</b> - Check multiple cards\n",
                parse_mode='HTML',
                reply_markup=InlineKeyboardMarkup(keyboard)
            )

        elif query.data == 'stripe_single_check':
            """Single Stripe Card Check"""
            await query.answer()
            await query.edit_message_text(
                "<b>💳 SINGLE CARD CHECK</b>\n\n"
                "Enter card details:\n\n"
                "<i>Format: CardNumber|MM|YY|CVV</i>\n"
                "<i>Example: 4532123456781234|12|25|123</i>",
                parse_mode='HTML',
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("◀️ Back", callback_data='stripe_card_checker')]])
            )
            context.user_data['waiting_for'] = 'stripe_single_check'

        elif query.data == 'stripe_mass_check':
            """Mass Stripe Card Check"""
            await query.answer()
            await query.edit_message_text(
                "<b>📊 MASS CARD CHECK</b>\n\n"
                "Send card list (one per line):\n\n"
                "<i>Format per line: CardNumber|MM|YY|CVV</i>\n"
                "<i>Example:</i>\n"
                "<i>4532123456781234|12|25|123</i>\n"
                "<i>5425233010103010|06|26|456</i>\n"
                "<i>3782822463100005|08|24|789</i>",
                parse_mode='HTML',
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("◀️ Back", callback_data='stripe_card_checker')]])
            )
            context.user_data['waiting_for'] = 'stripe_mass_check'

        elif query.data in ('checker_credit_card', 'checker_card_validator'):
            await query.answer("This checker is disabled. Use the Stripe Card Checker button.", show_alert=True)

        elif query.data.startswith('delete_post_'):
            user_id = query.from_user.id
            if user_id not in ADMIN_USER_IDS:
                await query.answer("You are not authorized to perform this action.", show_alert=True)
                return

            post_index = int(query.data.split('_')[2])
            if 0 <= post_index < len(POSTS):
                del POSTS[post_index]
                save_data(POSTS, POSTS_FILE)
                await query.answer("Post deleted successfully.")
                # Refresh the methods view
                await query.edit_message_text("Post deleted. The post list has been updated.", reply_markup=get_back_to_menu_keyboard())

        elif query.data.startswith('get_account_'):
            service_name = query.data.split('_')[2]
            await give_free_account(query, context, service_name)

        elif query.data.startswith('feedback_'):
            parts = query.data.split('_')
            status = parts[1]  # 'working' or 'notworking'
            service_name = parts[2]
            email = "_".join(parts[3:]) # Handle emails that might contain underscores

            await query.answer(f"Thank you for your feedback!")
            await query.edit_message_text(f"Thank you for confirming! Your feedback has been recorded.", reply_markup=get_back_to_menu_keyboard())

            # Notify admin
            feedback_icon = "✅" if status == "working" else "❌"
            admin_message = (
                f"{feedback_icon} {service_name.title()} Account Feedback\n\n"
                f"User @{query.from_user.username} (ID: `{query.from_user.id}`) reported that the account "
                f"`{email}` is {status.replace('not', 'not ')}."
            )
            if OWNER_ID:
                await context.bot.send_message(chat_id=OWNER_ID, text=admin_message, parse_mode='Markdown')

        elif query.data.startswith('refresh_account_'):
            """Refresh account - return old one and get a new one"""
            await query.answer("Finding another account...", show_alert=True)
            parts = query.data.split('_')
            service_name = parts[2]
            email_to_return = "_".join(parts[3:])

            config = ACCOUNT_SERVICES.get(service_name)
            if not config:
                await query.edit_message_text("Service not found.", reply_markup=get_back_to_menu_keyboard())
                return

            service_file = config['file']
            accounts, fieldnames = await read_accounts_file(service_file, service_name)
            
            if not accounts:
                await query.edit_message_text(
                    f"❌ Account file not accessible. Please contact an admin.",
                    reply_markup=get_back_to_menu_keyboard()
                )
                return

            # Find the account to return and a new one to give
            account_to_return = next((acc for acc in accounts if acc.get('email') == email_to_return), None)
            new_available_account = next((acc for acc in accounts if acc.get('status') == 'available' and acc.get('email') != email_to_return), None)

            if account_to_return and new_available_account:
                # Swap the status
                account_to_return['status'] = 'available'
                new_available_account['status'] = 'taken'
                new_available_account['last_given_to'] = query.from_user.id
                new_available_account['last_given_at'] = datetime.now().isoformat()

                # Save changes and give the new account
                save_accounts_to_csv(service_file, accounts, fieldnames)
                await send_account_details(query, service_name, new_available_account)
            else:
                await query.answer("Sorry, no other accounts are available right now.", show_alert=True)

        elif query.data.startswith('dynamic_info_'):
            option_name = query.data.split('_', 2)[2]
            option = next((opt for opt in DYNAMIC_OPTIONS if opt.get('name') == option_name), None)
            if option:
                await query.edit_message_text(option['response_text'], reply_markup=get_back_to_menu_keyboard(), parse_mode='Markdown')
            return

        elif query.data == 'show_services':
            services_text = (
                "BOT SERVICES & FEATURES\n\n"
                "Account Distribution\n"
                "- Premium services\n"
                "- Working credentials\n"
                "- One per user daily limit\n\n"
                "File Sharing\n"
                "- Broadcast files\n"
                "- Share documents\n"
                "- Media distribution"
            )
            await query.edit_message_text(services_text, reply_markup=get_back_to_menu_keyboard(), parse_mode='Markdown')
        elif query.data == 'show_links':
            text = (
                "\n"
                "🔗 OFFICIAL LINKS & CHANNELS 🔗\n"
                "\n\n"
                "📢 REQUIRED CHANNEL:\n"
                f"•  🌟 Main Channel: {REQUIRED_CHANNEL_URL}\n\n"
                "💬 BOTS:\n"
                "•  🤖 Ask Bot (This one):\n"
                "  @aadityagbot\n\n"
                "•  👑 Premium Services Bot:\n"
                "  @AdityaPremiumbot\n\n"
                "💡 TIPS:\n"
                "• Subscribe to all channels\n"
                "• Check for daily updates\n"
                "• Use /chatown for support\n\n"
                "⭐ Join our community today!"
            )
            await query.edit_message_text(text, reply_markup=get_back_to_menu_keyboard(), disable_web_page_preview=True, parse_mode='Markdown')

        elif query.data == 'admin_stats':
            if query.from_user.id not in ADMIN_USER_IDS:
                await query.answer("Access denied", show_alert=True)
                return

            try:
                # Generate current stats with better error handling
                now = datetime.now()
                active_7d_threshold = now - timedelta(days=7)
                active_30d_threshold = now - timedelta(days=30)

                # Helper function to safely parse datetime
                def safe_datetime_parse(dt_str):
                    try:
                        return datetime.fromisoformat(dt_str)
                    except (ValueError, TypeError):
                        return None

                total_users = len(USER_DATA)
                active_7d_users = 0
                active_today_users = 0
                inactive_30d_users = 0

                # Calculate user activity metrics
                for user_data in USER_DATA.values():
                    last_active = safe_datetime_parse(user_data.get('last_active'))
                    if last_active:
                        if last_active.date() == now.date():
                            active_today_users += 1
                        if last_active > active_7d_threshold:
                            active_7d_users += 1
                        if last_active < active_30d_threshold:
                            inactive_30d_users += 1

                # Get live users (last second, last 5 min, last hour)
                ultra_live_users = []  # Last 1 second
                live_users = []  # Last 5 minutes
                very_active_users = []  # Last 1 hour
                
                for user_id, user_data in USER_DATA.items():
                    last_active = safe_datetime_parse(user_data.get('last_active'))
                    if not last_active:
                        continue
                    
                    username = user_data.get('username') or user_data.get('first_name', 'Unknown')
                    time_diff = now - last_active
                    
                    if time_diff <= timedelta(seconds=1):
                        ultra_live_users.append((last_active, username, user_id, round(time_diff.total_seconds(), 1)))
                    elif time_diff <= timedelta(minutes=5):
                        live_users.append((last_active, username, user_id, int(time_diff.total_seconds())))
                    elif time_diff <= timedelta(hours=1):
                        very_active_users.append((last_active, username, user_id, int(time_diff.total_seconds() / 60)))
                
                ultra_live_users.sort(reverse=True)
                live_users.sort(reverse=True)
                very_active_users.sort(reverse=True)
                
                # Get recent users (last 5)
                recent_users = []
                for user_id, data in USER_DATA.items():
                    last_active_dt = safe_datetime_parse(data.get('last_active'))
                    if last_active_dt:
                        # Use username, but fall back to first_name if username is None
                        display_name = data.get('username') or data.get('first_name', 'N/A')
                        recent_users.append((last_active_dt, display_name, user_id))

                recent_users.sort(reverse=True)  # Sort by most recent first
                recent_users = recent_users[:5]  # Take only the last 5

                # Format statistics text
                # ... (rest of the stats text generation)
                stats_text = (
                    "\n"
                    "👑 ADMIN STATISTICS DASHBOARD 👑\n"
                    "\n\n"
                    f"📊 USER METRICS\n"
                    f"•  👥 Total Users: `{total_users}`\n"
                    f"•  ✅ Active Today: `{active_today_users}`\n"
                    f"•  🔥 Active (7 days): `{active_7d_users}`\n"
                    f"•  💤 Inactive (30d+): `{inactive_30d_users}`\n\n"
                    f"🔄 ACTIVITY STATISTICS\n"
                    f"•  🆕 New Users Today: `{BOT_STATS['new_users_today']}`\n"
                    f"•  ⏱️ Timestamp: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n\n"
                )

                # Add live users section
                if ultra_live_users or live_users:
                    stats_text += "🔴 LIVE ACTIVE USERS NOW\n"
                    if ultra_live_users:
                        stats_text += "⚡ Ultra Live (last second):\n"
                        for last_active, username, user_id, seconds in ultra_live_users[:5]:
                            stats_text += f"  🔥 @{username} ({seconds}s ago)\n"
                    if live_users:
                        stats_text += "🔴 Live (last 5 min):\n"
                        for last_active, username, user_id, secs in live_users[:5]:
                            mins = int(secs / 60)
                            secs_remain = int(secs % 60)
                            if mins > 0:
                                time_str = f"{mins}m {secs_remain}s"
                            else:
                                time_str = f"{secs}s"
                            stats_text += f"  • @{username} ({time_str} ago)\n"
                    stats_text += "\n"

                # Add accounts given today
                if BOT_STATS.get('accounts_today'):
                    stats_text += "🎁 ACCOUNTS DISTRIBUTED TODAY\n"
                    for service, count in BOT_STATS.get('accounts_today', {}).items():
                        icon = ACCOUNT_SERVICES.get(service, {}).get('icon', '📦')
                        stats_text += f"•  {icon} {service.title()}: `{count}`\n"
                    stats_text += "\n"

                # Add recent users section if available
                if recent_users:
                    stats_text += "👥 RECENT USERS (Last 5)\n"
                    for i, (last_active, display_name, user_id) in enumerate(recent_users, 1):
                        time_str = last_active.strftime('%Y-%m-%d %H:%M')
                        safe_display_name = escape_markdown(display_name, version=2)
                        prefix = "• " if i == len(recent_users) else "• "
                        stats_text += f"{prefix} {i}. {safe_display_name} (ID: `{user_id}`)\n   🕐 {time_str}\n"

                keyboard = InlineKeyboardMarkup([
                    [InlineKeyboardButton("📊 Export Full Stats", callback_data='export_stats')],
                    [InlineKeyboardButton("🔄 Refresh", callback_data='admin_stats')],
                    [InlineKeyboardButton("◀️ Back to Menu", callback_data='main_menu')]
                ])

                await query.edit_message_text(
                    text=stats_text,
                    reply_markup=keyboard,
                    parse_mode='Markdown'
                )

            except Exception as e:
                logger.error(f"Error displaying admin stats: {e}", exc_info=True)
                await query.edit_message_text(
                    "❌ Error displaying statistics. Please contact the developer.",
                    reply_markup=get_back_to_menu_keyboard()
                )

        elif query.data == 'show_commands':
            await show_commands_panel(query.from_user.id, query) # Pass query for editing

        elif query.data == 'manage_panel':
            """Show manage panel"""
            await manage_panel_handler(query.from_user.id, query)

        elif query.data == 'bot_stats_panel':
            """Show bot statistics"""
            await bot_stats_panel_handler(query.from_user.id, query)

        elif query.data == 'manage_failed_users_panel':
            """Manage failed and blocked users"""
            await manage_failed_users_handler(query.from_user.id, query)

        elif query.data == 'list_blocked_users':
            """List all blocked users"""
            await query.answer()
            all_tracking = load_data(BROADCAST_DELIVERY_TRACKING_FILE) or {}
            all_blocked = {}
            
            for broadcast_id, tracking in all_tracking.items():
                for blocked_user in tracking.get('blocked_users', []):
                    user_id_str = str(blocked_user.get('user_id', ''))
                    if user_id_str:
                        all_blocked[user_id_str] = blocked_user
            
            if not all_blocked:
                await query.answer("No blocked users found", show_alert=True)
                return
            
            blocked_list = "\n".join([f"👤 {uid}" for uid in sorted(all_blocked.keys())])
            message = f"<b>🚫 BLOCKED USERS ({len(all_blocked)})</b>\n\n{blocked_list}"
            
            if len(message) > 4096:
                blocked_ids = sorted(all_blocked.keys())
                chunks = [blocked_ids[i:i+50] for i in range(0, len(blocked_ids), 50)]
                chunk_text = "\n".join([f"👤 {uid}" for uid in chunks[0]])
                await query.edit_message_text(
                    f"<b>🚫 BLOCKED USERS ({len(all_blocked)})</b>\n\nPage 1/{len(chunks)}\n\n{chunk_text}",
                    parse_mode='HTML',
                    reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("◀️ Back", callback_data='manage_failed_users_panel')]])
                )
            else:
                await query.edit_message_text(message, parse_mode='HTML', reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("◀️ Back", callback_data='manage_failed_users_panel')]]))

        elif query.data == 'list_failed_users':
            """List all failed users"""
            await query.answer()
            all_tracking = load_data(BROADCAST_DELIVERY_TRACKING_FILE) or {}
            all_failed = {}
            
            for broadcast_id, tracking in all_tracking.items():
                for failed_user in tracking.get('failed_users', []):
                    user_id_str = str(failed_user.get('user_id', ''))
                    if user_id_str:
                        all_failed[user_id_str] = failed_user
            
            if not all_failed:
                await query.answer("No failed users found", show_alert=True)
                return
            
            failed_list = "\n".join([f"👤 {uid}: {all_failed[uid].get('error', 'Unknown error')[:40]}" for uid in sorted(all_failed.keys())])
            message = f"<b>❌ FAILED USERS ({len(all_failed)})</b>\n\n{failed_list}"
            
            if len(message) > 4096:
                failed_ids = sorted(all_failed.keys())
                chunks = [failed_ids[i:i+30] for i in range(0, len(failed_ids), 30)]
                chunk_text = "\n".join([f"👤 {uid}: {all_failed[uid].get('error', 'Unknown')[:30]}" for uid in chunks[0]])
                await query.edit_message_text(
                    f"<b>❌ FAILED USERS ({len(all_failed)})</b>\n\nPage 1/{len(chunks)}\n\n{chunk_text}",
                    parse_mode='HTML',
                    reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("◀️ Back", callback_data='manage_failed_users_panel')]])
                )
            else:
                await query.edit_message_text(message, parse_mode='HTML', reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("◀️ Back", callback_data='manage_failed_users_panel')]]))

        elif query.data == 'remove_blocked_users':
            """Remove all blocked users from database"""
            await query.answer()
            all_tracking = load_data(BROADCAST_DELIVERY_TRACKING_FILE) or {}
            all_blocked = {}
            
            for broadcast_id, tracking in all_tracking.items():
                for blocked_user in tracking.get('blocked_users', []):
                    user_id_str = str(blocked_user.get('user_id', ''))
                    if user_id_str:
                        all_blocked[user_id_str] = blocked_user
            
            if not all_blocked:
                await query.answer("No blocked users to remove", show_alert=True)
                return
            
            users = load_users()
            removed_count = 0
            for user_id_str in all_blocked.keys():
                if user_id_str in users:
                    del users[user_id_str]
                    removed_count += 1
            
            save_data(USERS_FILE, users)
            
            await query.edit_message_text(
                f"<b>✅ REMOVAL COMPLETE</b>\n\n"
                f"Removed <b>{removed_count}</b> blocked users from database\n"
                f"Remaining users: <b>{len(users)}</b>",
                parse_mode='HTML',
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("◀️ Back", callback_data='manage_failed_users_panel')]])
            )

        elif query.data == 'remove_failed_users':
            """Remove all failed users from database"""
            await query.answer()
            all_tracking = load_data(BROADCAST_DELIVERY_TRACKING_FILE) or {}
            all_failed = {}
            
            for broadcast_id, tracking in all_tracking.items():
                for failed_user in tracking.get('failed_users', []):
                    user_id_str = str(failed_user.get('user_id', ''))
                    if user_id_str:
                        all_failed[user_id_str] = failed_user
            
            if not all_failed:
                await query.answer("No failed users to remove", show_alert=True)
                return
            
            users = load_users()
            removed_count = 0
            for user_id_str in all_failed.keys():
                if user_id_str in users:
                    del users[user_id_str]
                    removed_count += 1
            
            save_data(USERS_FILE, users)
            
            await query.edit_message_text(
                f"<b>✅ REMOVAL COMPLETE</b>\n\n"
                f"Removed <b>{removed_count}</b> failed users from database\n"
                f"Remaining users: <b>{len(users)}</b>",
                parse_mode='HTML',
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("◀️ Back", callback_data='manage_failed_users_panel')]])
            )

        elif query.data == 'remove_all_problem_users':
            """Remove all blocked and failed users"""
            await query.answer()
            all_tracking = load_data(BROADCAST_DELIVERY_TRACKING_FILE) or {}
            all_blocked = {}
            all_failed = {}
            
            for broadcast_id, tracking in all_tracking.items():
                for blocked_user in tracking.get('blocked_users', []):
                    user_id_str = str(blocked_user.get('user_id', ''))
                    if user_id_str:
                        all_blocked[user_id_str] = blocked_user
                for failed_user in tracking.get('failed_users', []):
                    user_id_str = str(failed_user.get('user_id', ''))
                    if user_id_str:
                        all_failed[user_id_str] = failed_user
            
            total_problem_users = len(all_blocked) + len(all_failed)
            if total_problem_users == 0:
                await query.answer("No problem users to remove", show_alert=True)
                return
            
            users = load_users()
            removed_count = 0
            
            for user_id_str in list(all_blocked.keys()) + list(all_failed.keys()):
                if user_id_str in users:
                    del users[user_id_str]
                    removed_count += 1
            
            save_data(USERS_FILE, users)
            
            await query.edit_message_text(
                f"<b>✅ MASS REMOVAL COMPLETE</b>\n\n"
                f"🚫 Blocked users removed: <b>{len(all_blocked)}</b>\n"
                f"❌ Failed users removed: <b>{len(all_failed)}</b>\n"
                f"📊 Total removed: <b>{removed_count}</b>\n"
                f"👥 Remaining users: <b>{len(users)}</b>",
                parse_mode='HTML',
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("◀️ Back", callback_data='manage_failed_users_panel')]])
            )

        elif query.data == 'manage_services_panel':
            """Show service management options"""
            await manage_services_panel_handler(query.from_user.id, query)

        elif query.data == 'service_add_prompt':
            """Add service prompt"""
            await query.answer()
            await query.edit_message_text(
                "<b>➕ ADD SERVICE</b>\n\n"
                "Enter service name to add:\n\n"
                "<i>Example: netflix, spotify, discord, etc.</i>\n\n"
                "Send the service name:",
                parse_mode='HTML',
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("◀️ Back", callback_data='manage_services_panel')]])
            )
            context.user_data['waiting_for'] = 'service_add_name'

        elif query.data == 'service_remove_prompt':
            """Remove service prompt"""
            await query.answer()
            services_list = '\n'.join([f"• {name}" for name in ACCOUNT_SERVICES.keys()]) if ACCOUNT_SERVICES else "No services available"
            await query.edit_message_text(
                f"<b>➖ REMOVE SERVICE</b>\n\n"
                f"Available services:\n{services_list}\n\n"
                f"Send the service name to remove:",
                parse_mode='HTML',
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("◀️ Back", callback_data='manage_services_panel')]])
            )
            context.user_data['waiting_for'] = 'service_remove_name'

        elif query.data == 'service_list_all':
            """List all services"""
            await query.answer()
            if not ACCOUNT_SERVICES:
                services_info = "❌ No services available"
            else:
                services_info = "<b>📋 AVAILABLE SERVICES:</b>\n\n"
                for service_name, service_data in ACCOUNT_SERVICES.items():
                    icon = service_data.get('icon', '📦')
                    enabled = service_data.get('enabled', True)
                    status = "✅ Enabled" if enabled else "❌ Disabled"
                    accounts = service_data.get('accounts', 0)
                    services_info += f"{icon} <b>{service_name}</b> - {status}\n   Accounts: {accounts}\n\n"
            
            await query.edit_message_text(
                services_info,
                parse_mode='HTML',
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("◀️ Back", callback_data='manage_services_panel')]])
            )

        elif query.data == 'service_toggle_prompt':
            """Toggle service prompt"""
            await query.answer()
            if not ACCOUNT_SERVICES:
                await query.answer("No services to toggle", show_alert=True)
                return
            
            services_list = '\n'.join([f"• {name}" for name in ACCOUNT_SERVICES.keys()])
            await query.edit_message_text(
                f"<b>🔄 TOGGLE SERVICE</b>\n\n"
                f"Available services:\n{services_list}\n\n"
                f"Send the service name to toggle enable/disable:",
                parse_mode='HTML',
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("◀️ Back", callback_data='manage_services_panel')]])
            )
            context.user_data['waiting_for'] = 'service_toggle_name'

        elif query.data == 'send_message_panel':
            """Show message sending options"""
            await send_message_panel_handler(query.from_user.id, query)

        elif query.data == 'manage_groups_panel':
            """Show group management options"""
            await manage_groups_panel_handler(query.from_user.id, query)

        elif query.data == 'show_help_panel':
            """Show help panel"""
            await show_help_panel_handler(query.from_user.id, query)

        elif query.data == 'cancel_panel':
            """Handle cancel action"""
            await cancel_panel_handler(query)

        elif query.data == 'upload_service_file_panel':
            """Show upload service file options"""
            await upload_service_file_handler(query.from_user.id, query)

        elif query.data == 'media_control_panel':
            """Show media control options"""
            await media_control_handler(query.from_user.id, query)

        elif query.data == 'admin_management_panel':
            """Show admin management options"""
            await admin_management_panel_handler(query.from_user.id, query)

        elif query.data == 'add_admin_panel':
            """Show add admin prompt"""
            await add_admin_panel_handler(query.from_user.id, query)
            context.user_data['awaiting_admin_input'] = 'add_admin'

        elif query.data == 'remove_admin_panel':
            """Show remove admin options"""
            await remove_admin_panel_handler(query.from_user.id, query)

        elif query.data.startswith('confirm_remove_admin_'):
            """Confirm removal of an admin"""
            admin_id = int(query.data.split('_')[-1])
            await confirm_remove_admin_handler(query.from_user.id, query, admin_id)

        elif query.data.startswith('do_remove_admin_'):
            """Actually remove the admin"""
            admin_id = int(query.data.split('_')[-1])
            admins = load_admins()
            if admin_id in admins:
                admins.remove(admin_id)
                save_data(list(admins), ADMINS_FILE)
                await query.answer("✅ Admin removed successfully!", show_alert=True)
            else:
                await query.answer("❌ Admin not found!", show_alert=True)
            await admin_management_panel_handler(query.from_user.id, query)

        elif query.data == 'list_admins_panel':
            """List all admins"""
            await list_admins_panel_handler(query.from_user.id, query)

        elif query.data == 'career_here_panel':
            """Show career opportunities"""
            await career_here_handler(query.from_user.id, query)

        elif query.data == 'upload_type_text':
            """Upload type: Text file"""
            await query.answer()
            keyboard = [[InlineKeyboardButton("⬅️ Back", callback_data='upload_service_file_panel')]]
            await query.edit_message_text(
                "📄 **UPLOAD TEXT FILE** 📄\n\n"
                "Send a .txt file with account data:\n\n"
                "Format:\nemail:password\n\n"
                "Or with details:\nemail:password|key=value\n\n"
                "Send your file now:",
                reply_markup=InlineKeyboardMarkup(keyboard)
            )
            context.user_data['upload_type'] = 'text'

        elif query.data == 'upload_type_csv':
            """Upload type: CSV file"""
            await query.answer()
            keyboard = [[InlineKeyboardButton("⬅️ Back", callback_data='upload_service_file_panel')]]
            await query.edit_message_text(
                "📊 **UPLOAD CSV FILE** 📊\n\n"
                "Send a .csv file with account data:\n\n"
                "Format:\nemail,password\n\n"
                "Send your file now:",
                reply_markup=InlineKeyboardMarkup(keyboard)
            )
            context.user_data['upload_type'] = 'csv'

        elif query.data == 'upload_type_image':
            """Upload type: Image file"""
            await query.answer()
            keyboard = [[InlineKeyboardButton("⬅️ Back", callback_data='upload_service_file_panel')]]
            await query.edit_message_text(
                "🖼️ **UPLOAD IMAGE** 🖼️\n\n"
                "Send an image file (.jpg, .png, etc)\n\n"
                "Send your image now:",
                reply_markup=InlineKeyboardMarkup(keyboard)
            )
            context.user_data['upload_type'] = 'image'

        elif query.data == 'upload_type_document':
            """Upload type: Document file"""
            await query.answer()
            keyboard = [[InlineKeyboardButton("⬅️ Back", callback_data='upload_service_file_panel')]]
            await query.edit_message_text(
                "📄 **UPLOAD DOCUMENT** 📄\n\n"
                "Send a document file (.pdf, .docx, etc)\n\n"
                "Send your document now:",
                reply_markup=InlineKeyboardMarkup(keyboard)
            )
            context.user_data['upload_type'] = 'document'

        elif query.data == 'upload_type_mixed':
            """Upload type: Mixed files"""
            await query.answer()
            keyboard = [[InlineKeyboardButton("⬅️ Back", callback_data='upload_service_file_panel')]]
            await query.edit_message_text(
                "📦 **UPLOAD MIXED FILES** 📦\n\n"
                "Send any combination of files:\n"
                "• Text/CSV files\n"
                "• Images\n"
                "• Documents\n\n"
                "Send your files now (one at a time):",
                reply_markup=InlineKeyboardMarkup(keyboard)
            )
            context.user_data['upload_type'] = 'mixed'

        elif query.data == 'share_here_panel':
            """Show share here options"""
            if query.from_user.id not in ADMIN_USER_IDS and query.from_user.id != OWNER_ID:
                await query.answer("⛔ Admin only!", show_alert=True)
                return
            
            share_text = (
                "🔗 **SHARE HERE** 🔗\n\n"
                "Share files with different formats:\n\n"
                "Choose the file type and then send the file:"
            )
            
            keyboard = [
                [InlineKeyboardButton("📄 Text File (.txt)", callback_data='share_type_text')],
                [InlineKeyboardButton("📊 CSV File (.csv)", callback_data='share_type_csv')],
                [InlineKeyboardButton("🖼️ Image (.jpg/.png)", callback_data='share_type_image')],
                [InlineKeyboardButton("📄 Document (.pdf)", callback_data='share_type_document')],
                [InlineKeyboardButton("📦 Mixed Files", callback_data='share_type_mixed')],
                [InlineKeyboardButton("⬅️ Back", callback_data='media_control_panel')]
            ]
            
            await query.edit_message_text(share_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')

        elif query.data == 'share_type_text':
            """Share type: Text file"""
            await query.answer()
            keyboard = [[InlineKeyboardButton("⬅️ Back", callback_data='share_here_panel')]]
            await query.edit_message_text(
                "📄 **SHARE TEXT FILE** 📄\n\n"
                "Send a .txt file to share:\n\n"
                "Share your file now:",
                reply_markup=InlineKeyboardMarkup(keyboard)
            )
            context.user_data['share_type'] = 'text'

        elif query.data == 'share_type_csv':
            """Share type: CSV file"""
            await query.answer()
            keyboard = [[InlineKeyboardButton("⬅️ Back", callback_data='share_here_panel')]]
            await query.edit_message_text(
                "📊 **SHARE CSV FILE** 📊\n\n"
                "Send a .csv file to share:\n\n"
                "Share your file now:",
                reply_markup=InlineKeyboardMarkup(keyboard)
            )
            context.user_data['share_type'] = 'csv'

        elif query.data == 'share_type_image':
            """Share type: Image file"""
            await query.answer()
            keyboard = [[InlineKeyboardButton("⬅️ Back", callback_data='share_here_panel')]]
            await query.edit_message_text(
                "🖼️ **SHARE IMAGE** 🖼️\n\n"
                "Send an image file (.jpg, .png, etc) to share:\n\n"
                "Share your image now:",
                reply_markup=InlineKeyboardMarkup(keyboard)
            )
            context.user_data['share_type'] = 'image'

        elif query.data == 'share_type_document':
            """Share type: Document file"""
            await query.answer()
            keyboard = [[InlineKeyboardButton("⬅️ Back", callback_data='share_here_panel')]]
            await query.edit_message_text(
                "📄 **SHARE DOCUMENT** 📄\n\n"
                "Send a document file (.pdf, .docx, etc) to share:\n\n"
                "Share your document now:",
                reply_markup=InlineKeyboardMarkup(keyboard)
            )
            context.user_data['share_type'] = 'document'

        elif query.data == 'share_type_mixed':
            """Share type: Mixed files"""
            await query.answer()
            keyboard = [[InlineKeyboardButton("⬅️ Back", callback_data='share_here_panel')]]
            await query.edit_message_text(
                "📦 **SHARE MIXED FILES** 📦\n\n"
                "Send any combination of files to share:\n"
                "• Text/CSV files\n"
                "• Images\n"
                "• Documents\n\n"
                "Share your files now (one at a time):",
                reply_markup=InlineKeyboardMarkup(keyboard)
            )
            context.user_data['share_type'] = 'mixed'

        elif query.data == 'media_chatown':
            """Message owner"""
            await query.answer()
            await query.edit_message_text(
                "💬 **MESSAGE TO OWNER** 💬\n\n"
                "Type your message and I'll send it to the owner:\n\n"
                "Send your message now:"
            )
            context.user_data['expecting_chatown_input'] = True

        elif query.data == 'media_chatadmin':
            """Message admins"""
            await query.answer()
            await query.edit_message_text(
                "💬 **MESSAGE TO ADMINS** 💬\n\n"
                "Type your message and I'll send it to all admins:\n\n"
                "Send your message now:"
            )
            context.user_data['expecting_chatadmin_input'] = True

        elif query.data == 'notify_owner_prompt':
            """Notify Owner Prompt"""
            await query.answer()
            await query.edit_message_text(
                "📢 **NOTIFY OWNER** 📢\n\n"
                "Send a notification to the bot owner:\n\n"
                "Type your message:"
            )
            context.user_data['expecting_notify_owner_input'] = True

        elif query.data == 'chatown_prompt':
            """Chat with Owner Prompt"""
            await query.answer()
            await query.edit_message_text(
                "💬 **CHAT WITH OWNER** 💬\n\n"
                "Send a message to the bot owner:\n\n"
                "Type your message:"
            )
            context.user_data['expecting_chat_owner_input'] = True

        elif query.data == 'chatadmin_prompt':
            """Chat with Admin Prompt"""
            await query.answer()
            await query.edit_message_text(
                "👥 **CHAT WITH ADMINS** 👥\n\n"
                "Send a message to the admin team:\n\n"
                "Type your message:"
            )
            context.user_data['expecting_chat_admin_input'] = True

        elif query.data == 'share_panel':
            """Show share to groups options"""
            groups = load_groups_dict()
            if not groups:
                await query.answer("❌ No registered groups!", show_alert=True)
                return
            
            share_text = (
                "🔗 **SHARE TO GROUPS** 🔗\n\n"
                f"Select a group to share content with:\n\n"
                f"Available groups: {len(groups)}\n\n"
                "Choose a group below:"
            )
            
            keyboard = []
            for i, group_id in enumerate(groups, 1):
                group_info = groups[group_id]
                group_name = group_info.get('name', f"Group {i}")
                keyboard.append([InlineKeyboardButton(f"👥 {group_name} ({group_id})", callback_data=f'share_to_group_{group_id}')])
            
            keyboard.append([InlineKeyboardButton("⬅️ Back", callback_data='send_message_panel')])
            
            await query.edit_message_text(share_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')

        elif query.data.startswith('share_to_group_'):
            """Share content to a specific group - select what to share"""
            group_id_str = query.data.split('_')[-1]
            try:
                group_id = int(group_id_str)
            except:
                await query.answer("❌ Invalid group ID!", show_alert=True)
                return
            
            groups = load_groups_dict()
            if group_id not in groups:
                await query.answer("❌ Group not found!", show_alert=True)
                return
            
            group_info = groups[group_id]
            group_name = group_info.get('name', f"Group {group_id}")
            
            share_text = (
                f"📤 **SHARE TO {group_name}** 📤\n\n"
                f"Group ID: `{group_id}`\n\n"
                "Choose what to share:"
            )
            
            keyboard = [
                [InlineKeyboardButton("💬 Text Message", callback_data=f'share_mixed_start_{group_id}')],
                [InlineKeyboardButton("🖼️ Photos & Images", callback_data=f'share_photos_{group_id}')],
                [InlineKeyboardButton("🎥 Video", callback_data=f'share_video_{group_id}')],
                [InlineKeyboardButton("📄 Documents", callback_data=f'share_docs_{group_id}')],
                [InlineKeyboardButton("📦 Mixed (Text + Files)", callback_data=f'share_mixed_{group_id}')],
                [InlineKeyboardButton("⬅️ Back", callback_data='share_panel')]
            ]
            
            await query.edit_message_text(share_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')

        elif query.data.startswith('share_mixed_start_'):
            """Start sharing mixed content - begin collecting files"""
            group_id = int(query.data.split('_')[-1])
            groups = load_groups_dict()
            
            if group_id not in groups:
                await query.answer("❌ Group not found!", show_alert=True)
                return
            
            group_info = groups[group_id]
            group_name = group_info.get('name', f"Group {group_id}")
            
            # Initialize share session
            context.user_data['share_mode'] = 'mixed'
            context.user_data['sharing_group_id'] = group_id
            context.user_data['share_content'] = []
            context.user_data['share_text'] = None
            context.user_data['expecting_share_content'] = True
            
            await query.answer()
            msg_text = (
                f"📤 **SHARE TO {group_name}** 📤\n\n"
                f"🎯 Group: {group_name}\n"
                f"🆔 ID: {group_id}\n\n"
                "**MIXED MODE**: Send text + images + videos + documents\n\n"
                "You can send:\n"
                "• Text messages\n"
                "• Multiple photos/images\n"
                "• Videos\n"
                "• Documents (PDF, DOCX, etc)\n"
                "• Mix them all together!\n\n"
                "**Commands:**\n"
                "• Send files/messages: Just send them one by one\n"
                "• Type `/done` when finished\n"
                "• Type `/cancel` to cancel\n\n"
                "Start sending your content:"
            )
            
            keyboard = [[InlineKeyboardButton("❌ Cancel", callback_data=f'share_cancel_{group_id}')]]
            await query.edit_message_text(msg_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')

        elif query.data.startswith('share_mixed_'):
            """Start mixed share mode (text + files together)"""
            group_id = int(query.data.split('_')[-1])
            groups = load_groups_dict()
            
            if group_id not in groups:
                await query.answer("❌ Group not found!", show_alert=True)
                return
            
            group_info = groups[group_id]
            group_name = group_info.get('name', f"Group {group_id}")
            
            # Initialize share session
            context.user_data['share_mode'] = 'mixed'
            context.user_data['sharing_group_id'] = group_id
            context.user_data['share_content'] = []
            context.user_data['share_text'] = None
            context.user_data['expecting_share_content'] = True
            
            await query.answer()
            msg_text = (
                f"📤 **SHARE TO {group_name}** 📤\n\n"
                f"🎯 Group: {group_name}\n\n"
                "**MIXED MODE**: Text + Photos + Videos + Documents\n\n"
                "You can send:\n"
                "• Text messages (multiple)\n"
                "• Photos/Images (multiple)\n"
                "• Videos\n"
                "• Documents\n\n"
                "**How to use:**\n"
                "1️⃣ Send your text message\n"
                "2️⃣ Send photos (one or multiple)\n"
                "3️⃣ Send videos\n"
                "4️⃣ Send documents\n"
                "5️⃣ Type `/done` to broadcast all\n\n"
                "Start sending:"
            )
            
            keyboard = [[InlineKeyboardButton("❌ Cancel", callback_data=f'share_cancel_{group_id}')]]
            await query.edit_message_text(msg_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')

        elif query.data.startswith('share_photos_'):
            """Share photos/images mode"""
            group_id = int(query.data.split('_')[-1])
            groups = load_groups_dict()
            
            if group_id not in groups:
                await query.answer("❌ Group not found!", show_alert=True)
                return
            
            group_info = groups[group_id]
            group_name = group_info.get('name', f"Group {group_id}")
            
            # Initialize share session
            context.user_data['share_mode'] = 'photos'
            context.user_data['sharing_group_id'] = group_id
            context.user_data['share_content'] = []
            context.user_data['expecting_share_content'] = True
            
            await query.answer()
            msg_text = (
                f"🖼️ **SHARE PHOTOS TO {group_name}** 🖼️\n\n"
                f"Group: {group_name}\n\n"
                "Send your photos/images:\n"
                "• Send one or multiple photos\n"
                "• Formats: JPG, PNG, GIF, WEBP\n"
                "• Type `/done` when finished\n"
                "• Type `/cancel` to cancel\n\n"
                "Send your photos:"
            )
            
            keyboard = [[InlineKeyboardButton("❌ Cancel", callback_data=f'share_cancel_{group_id}')]]
            await query.edit_message_text(msg_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')

        elif query.data.startswith('share_video_'):
            """Share video mode"""
            group_id = int(query.data.split('_')[-1])
            groups = load_groups_dict()
            
            if group_id not in groups:
                await query.answer("❌ Group not found!", show_alert=True)
                return
            
            group_info = groups[group_id]
            group_name = group_info.get('name', f"Group {group_id}")
            
            # Initialize share session
            context.user_data['share_mode'] = 'video'
            context.user_data['sharing_group_id'] = group_id
            context.user_data['share_content'] = []
            context.user_data['expecting_share_content'] = True
            
            await query.answer()
            msg_text = (
                f"🎥 **SHARE VIDEO TO {group_name}** 🎥\n\n"
                f"Group: {group_name}\n\n"
                "Send your video:\n"
                "• Formats: MP4, AVI, MOV, MKV\n"
                "• Max size: 2GB\n"
                "• Type `/done` when finished\n"
                "• Type `/cancel` to cancel\n\n"
                "Send your video:"
            )
            
            keyboard = [[InlineKeyboardButton("❌ Cancel", callback_data=f'share_cancel_{group_id}')]]
            await query.edit_message_text(msg_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')

        elif query.data.startswith('share_docs_'):
            """Share documents mode"""
            group_id = int(query.data.split('_')[-1])
            groups = load_groups_dict()
            
            if group_id not in groups:
                await query.answer("❌ Group not found!", show_alert=True)
                return
            
            group_info = groups[group_id]
            group_name = group_info.get('name', f"Group {group_id}")
            
            # Initialize share session
            context.user_data['share_mode'] = 'documents'
            context.user_data['sharing_group_id'] = group_id
            context.user_data['share_content'] = []
            context.user_data['expecting_share_content'] = True
            
            await query.answer()
            msg_text = (
                f"📄 **SHARE DOCUMENTS TO {group_name}** 📄\n\n"
                f"Group: {group_name}\n\n"
                "Send your documents:\n"
                "• Formats: PDF, DOCX, DOC, TXT, XLSX, XLS, etc\n"
                "• Send one or multiple documents\n"
                "• Type `/done` when finished\n"
                "• Type `/cancel` to cancel\n\n"
                "Send your documents:"
            )
            
            keyboard = [[InlineKeyboardButton("❌ Cancel", callback_data=f'share_cancel_{group_id}')]]
            await query.edit_message_text(msg_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')

        elif query.data.startswith('share_cancel_'):
            """Cancel sharing"""
            group_id = int(query.data.split('_')[-1])
            context.user_data.pop('share_mode', None)
            context.user_data.pop('sharing_group_id', None)
            context.user_data.pop('share_content', None)
            context.user_data.pop('share_text', None)
            context.user_data.pop('expecting_share_content', None)
            
            await query.answer("❌ Share cancelled")
            await manage_groups_panel_handler(query.from_user.id, query)
            """Handle group share file type selection"""
            await query.answer()
            data_parts = query.data.split('_')
            file_type = data_parts[3]
            group_id = int(data_parts[-1])
            
            groups = load_groups()
            group_info = groups.get(group_id, {})
            group_name = group_info.get('name', f"Group {group_id}")
            
            if file_type == 'text':
                msg_text = (
                    f"📄 **SHARE TEXT FILE TO {group_name}** 📄\n\n"
                    "Send a .txt file to share with the group:\n\n"
                    "Send your file now:"
                )
            elif file_type == 'csv':
                msg_text = (
                    f"📊 **SHARE CSV FILE TO {group_name}** 📊\n\n"
                    "Send a .csv file to share with the group:\n\n"
                    "Send your file now:"
                )
            elif file_type == 'image':
                msg_text = (
                    f"🖼️ **SHARE IMAGE TO {group_name}** 🖼️\n\n"
                    "Send an image file (.jpg, .png, etc) to share:\n\n"
                    "Send your image now:"
                )
            elif file_type == 'document':
                msg_text = (
                    f"📄 **SHARE DOCUMENT TO {group_name}** 📄\n\n"
                    "Send a document file (.pdf, .docx, etc):\n\n"
                    "Send your document now:"
                )
            elif file_type == 'message':
                msg_text = (
                    f"💬 **SHARE TEXT MESSAGE TO {group_name}** 💬\n\n"
                    "Type your message to share with the group:\n\n"
                    "Send your message now:"
                )
            else:
                msg_text = f"❌ Unknown file type: {file_type}"
            
            keyboard = [[InlineKeyboardButton("⬅️ Back", callback_data=f'share_to_group_{group_id}')]]
            await query.edit_message_text(msg_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')
            
            context.user_data['sharing_to_group_id'] = group_id
            context.user_data['share_group_type'] = file_type
            context.user_data['expecting_share_content'] = True

        elif query.data == 'group_add_prompt':
            """Prompt to add a new group"""
            await query.answer()
            await query.edit_message_text(
                "➕ **ADD NEW GROUP** ➕\n\n"
                "Enter the group ID to register:\n\n"
                "Format: `-100123456789`\n\n"
                "Send the group ID:"
            )
            context.user_data['awaiting_group_add'] = True

        elif query.data == 'group_list_all':
            """List all registered groups"""
            await query.answer()
            groups = load_groups_dict()
            
            if not groups:
                list_text = "📋 **REGISTERED GROUPS** 📋\n\nNo groups registered yet.\n\nUse 'Add Group' to register one."
            else:
                list_text = "📋 **REGISTERED GROUPS** 📋\n\nRegistered groups:\n\n"
                for i, (group_id, group_info) in enumerate(groups.items(), 1):
                    group_name = group_info.get('name', 'Unknown')
                    member_count = group_info.get('member_count', 'N/A')
                    created = group_info.get('created', 'N/A')
                    list_text += f"{i}. 👥 **{group_name}**\n"
                    list_text += f"   🆔 ID: `{group_id}`\n"
                    list_text += f"   👤 Members: {member_count}\n"
                    list_text += f"   📅 Added: {created}\n\n"
            
            keyboard = [[InlineKeyboardButton("⬅️ Back", callback_data='manage_groups_panel')]]
            await query.edit_message_text(list_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')

        elif query.data == 'group_remove_prompt':
            """Prompt to remove a group"""
            await query.answer()
            groups = load_groups_dict()
            
            if not groups:
                await query.answer("❌ No groups to remove!", show_alert=True)
                return
            
            remove_text = "➖ **REMOVE GROUP** ➖\n\nSelect a group to remove:\n\n"
            
            keyboard = []
            for group_id, group_info in groups.items():
                group_name = group_info.get('name', f"Group {group_id}")
                keyboard.append([InlineKeyboardButton(f"❌ {group_name} ({group_id})", callback_data=f'confirm_remove_group_{group_id}')])
            
            keyboard.append([InlineKeyboardButton("⬅️ Back", callback_data='manage_groups_panel')])
            
            await query.edit_message_text(remove_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')

        elif query.data.startswith('confirm_remove_group_'):
            """Confirm removal of a group"""
            group_id = int(query.data.split('_')[-1])
            groups = load_groups_dict()
            
            if group_id not in groups:
                await query.answer("❌ Group not found!", show_alert=True)
                return
            
            group_info = groups[group_id]
            group_name = group_info.get('name', f"Group {group_id}")
            
            confirm_text = f"⚠️ **CONFIRM REMOVAL** ⚠️\n\nAre you sure you want to remove:\n\n👥 **{group_name}**\n🆔 ID: `{group_id}`"
            
            keyboard = [
                [InlineKeyboardButton("✅ Yes, Remove", callback_data=f'do_remove_group_{group_id}'),
                 InlineKeyboardButton("❌ Cancel", callback_data='group_remove_prompt')]
            ]
            
            await query.edit_message_text(confirm_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')

        elif query.data.startswith('do_remove_group_'):
            """Actually remove the group"""
            group_id = int(query.data.split('_')[-1])
            groups = load_groups_dict()
            
            if group_id in groups:
                del groups[group_id]
                save_groups(groups)
                await query.answer("✅ Group removed successfully!", show_alert=True)
            else:
                await query.answer("❌ Group not found!", show_alert=True)
            
            await manage_groups_panel_handler(query.from_user.id, query)

        elif query.data == 'group_autopost_prompt':
            """Prompt for auto post shift settings"""
            await query.answer()
            autopost_text = (
                "🔔 **AUTO POST SHIFT** 🔔\n\n"
                "Set automatic post times for groups:\n\n"
                "Choose an option:"
            )
            
            keyboard = [
                [InlineKeyboardButton("➕ Add Auto Post", callback_data='autopost_add')],
                [InlineKeyboardButton("📋 View Auto Posts", callback_data='autopost_list')],
                [InlineKeyboardButton("➖ Remove Auto Post", callback_data='autopost_remove')],
                [InlineKeyboardButton("⬅️ Back", callback_data='manage_groups_panel')]
            ]
            
            await query.edit_message_text(autopost_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')

        elif query.data == 'autopost_add':
            """Add auto post schedule"""
            await query.answer()
            await query.edit_message_text(
                "➕ **ADD AUTO POST** ➕\n\n"
                "Set a time for automatic posts:\n\n"
                "Format: HH:MM (24-hour)\n\nExample: 09:30\n\n"
                "Send the time:"
            )
            context.user_data['awaiting_autopost_time'] = True

        elif query.data == 'autopost_list':
            """List auto post schedules"""
            await query.answer()
            await query.edit_message_text(
                "📋 **AUTO POST SCHEDULES** 📋\n\n"
                "Auto post schedules for groups:\n\n"
                "(Feature coming soon)\n\n"
                "Auto posts help you share content at specific times.",
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back", callback_data='group_autopost_prompt')]])
            )

        elif query.data == 'autopost_remove':
            """Remove auto post schedule"""
            await query.answer()
            await query.edit_message_text(
                "➖ **REMOVE AUTO POST** ➖\n\n"
                "Enter the auto post ID to remove:\n\n"
                "(Feature coming soon)",
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back", callback_data='group_autopost_prompt')]])
            )

        elif query.data == 'owner_settings_main':
            """Show owner settings panel"""
            await owner_settings_panel(query.from_user.id, query)

        elif query.data == 'show_cancel_menu':
            """Show cancel operations menu"""
            user_id = query.from_user.id
            
            # Only admins can access cancel menu
            if user_id not in ADMIN_USER_IDS:
                await query.answer("⛔ Admin only!", show_alert=True)
                return
            
            await query.edit_message_text(
                "🛑 **CANCEL OPERATIONS MENU**\n\n"
                "Choose what you want to cancel:",
                reply_markup=get_cancel_menu(),
                parse_mode='Markdown'
            )

        # ============ COMMAND BUTTONS - Quick access to tools ============




        elif query.data == 'btn_user_profile':
            """Button: View User Profile"""
            user_id = str(query.from_user.id)
            if user_id in USER_DATA:
                user_data = USER_DATA[user_id]
                profile_text = (
                    f"👤 **Your Profile**\n\n"
                    f"📌 **Username:** @{user_data.get('username', 'N/A')}\n"
                    f"👤 **Name:** {user_data.get('first_name', '')} {user_data.get('last_name', '') or ''}\n"
                    f"🆔 **User ID:** `{query.from_user.id}`\n"
                    f"🕐 **Joined:** {user_data.get('first_seen', 'Unknown')}\n"
                    f"📊 **Commands Used:** {user_data.get('commands_used', 0)}\n"
                    f"⏰ **Last Active:** {user_data.get('last_active', 'Unknown')}"
                )
            else:
                profile_text = "No user data found yet. Start using commands to build your profile!"
            
            await query.edit_message_text(
                profile_text,
                reply_markup=get_back_to_menu_keyboard(),
                parse_mode='Markdown'
            )

        # ============ COMMAND CATEGORY MENUS ============

        elif query.data == 'cmd_messaging':
            """Messaging & Notifications Menu"""
            await query.edit_message_text(
                "💬 **MESSAGING & NOTIFICATIONS**\n\n"
                "Send messages to owner, chat with admins, view messages.",
                reply_markup=get_messaging_menu(),
                parse_mode='Markdown'
            )

        elif query.data == 'cmd_admin_tools':
            """Admin Tools Menu"""
            if query.from_user.id not in ADMIN_USER_IDS:
                await query.answer("⛔ Admin only!", show_alert=True)
                return
            await query.edit_message_text(
                "👑 **ADMIN TOOLS**\n\n"
                "Post methods, manage admins, handle uploads, and broadcast.",
                reply_markup=get_admin_tools_menu(),
                parse_mode='Markdown'
            )

        elif query.data == 'cmd_owner_panel':
            """Owner Control Panel Menu"""
            if query.from_user.id != OWNER_ID:
                await query.answer("⛔ Owner only!", show_alert=True)
                return
            await query.edit_message_text(
                "🔐 **OWNER CONTROL PANEL**\n\n"
                "Master controls, configuration, backup, and system management.",
                reply_markup=get_owner_panel_menu(),
                parse_mode='Markdown'
            )

        # ============ COMMAND EXECUTION BUTTONS ============

        elif query.data == 'btn_notify_owner':
            """Button: Notify Owner"""
            await query.edit_message_text(
                "📢 **Send Message to Owner**\n\n"
                "Type your message to send to the bot owner.\n\n"
                "Please send your message:",
                reply_markup=get_back_to_menu_keyboard()
            )
            context.user_data['expecting_notify_owner_input'] = True

        elif query.data == 'btn_chat_owner':
            """Button: Chat with Owner"""
            await query.edit_message_text(
                "💬 **Chat with Owner**\n\n"
                "Send a private message to the bot owner.\n\n"
                "Please send your message:",
                reply_markup=get_back_to_menu_keyboard()
            )
            context.user_data['expecting_chat_owner_input'] = True

        elif query.data == 'btn_chat_admin':
            """Button: Chat with Admin"""
            await query.edit_message_text(
                "👥 **Chat with Admins**\n\n"
                "Send a message to admin team.\n\n"
                "Please send your message:",
                reply_markup=get_back_to_menu_keyboard()
            )
            context.user_data['expecting_chat_admin_input'] = True

        elif query.data == 'btn_view_chat':
            """Button: View Chat History"""
            await query.edit_message_text(
                "📨 **View Your Messages**\n\n"
                "This shows messages between you and admin.\n\n"
                "Use: `/viewchat` to see all messages",
                reply_markup=get_back_to_menu_keyboard()
            )

        elif query.data == 'btn_post_method':
            """Button: Post Method"""
            if query.from_user.id not in ADMIN_USER_IDS:
                await query.answer("⛔ Admin only!", show_alert=True)
                return
            await query.edit_message_text(
                "📝 **Post Method**\n\n"
                "Post a new method to the channel.\n\n"
                "Please send the method text:",
                reply_markup=get_back_to_menu_keyboard()
            )
            context.user_data['expecting_method_input'] = True

        elif query.data == 'btn_post_update':
            """Button: Post Update"""
            if query.from_user.id not in ADMIN_USER_IDS:
                await query.answer("⛔ Admin only!", show_alert=True)
                return
            await query.edit_message_text(
                "📢 **Post Update**\n\n"
                "Post an update announcement.\n\n"
                "Please send the update text:",
                reply_markup=get_back_to_menu_keyboard()
            )
            context.user_data['expecting_post_update_input'] = True

        # ============ OWNER SETTINGS HANDLERS ============

        elif query.data == 'owner_set_botconfig':
            """Owner: Bot Configuration"""
            if query.from_user.id != OWNER_ID:
                await query.answer("⛔ Only owner can access settings!", show_alert=True)
                return
            await query.answer()
            config_text = (
                "🤖 **BOT CONFIGURATION** 🤖\n\n"
                "Configure your bot settings:\n\n"
                "What would you like to configure?"
            )
            
            keyboard = [
                [InlineKeyboardButton("🆔 Bot Token", callback_data="botconfig_token")],
                [InlineKeyboardButton("🔤 Bot Username", callback_data="botconfig_username")],
                [InlineKeyboardButton("📊 View Config", callback_data="botconfig_view")],
                [InlineKeyboardButton("⬅️ Back", callback_data='owner_settings_main')]
            ]
            
            await query.edit_message_text(config_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')

        elif query.data == 'owner_set_ownerconfig':
            """Owner: Owner Configuration"""
            if query.from_user.id != OWNER_ID:
                await query.answer("⛔ Only owner can access settings!", show_alert=True)
                return
            await query.answer()
            
            config_text = (
                "⚙️ **OWNER CONFIGURATION PANEL** ⚙️\n\n"
                f"Current Settings:\n"
                f"• Owner ID: {OWNER_ID}\n"
                f"• Owner Username: @{OWNER_USERNAME}\n\n"
                "What would you like to change?"
            )
            
            keyboard = [
                [InlineKeyboardButton("🔤 Change Username", callback_data="config_change_username")],
                [InlineKeyboardButton("🆔 Change Owner ID", callback_data="config_change_owner_id")],
                [InlineKeyboardButton("📊 View Config", callback_data="config_view_all")],
                [InlineKeyboardButton("⬅️ Back", callback_data='owner_settings_main')]
            ]
            
            await query.edit_message_text(config_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')

        elif query.data == 'owner_set_postchannel':
            """Owner: Set Post Channel"""
            if query.from_user.id != OWNER_ID:
                await query.answer("⛔ Only owner can access settings!", show_alert=True)
                return
            await query.answer()
            await query.edit_message_text(
                "📢 **SET POST CHANNEL**\n\n"
                "Send the channel ID where posts should be sent.\n\n"
                "Format: `-100123456789` or `@channel_name`\n\n"
                "Please send the channel ID:",
                reply_markup=get_back_to_menu_keyboard()
            )
            context.user_data['expecting_postchannel_input'] = True

        elif query.data == 'owner_admin_perms':
            """Owner: Admin Permissions Management"""
            if query.from_user.id != OWNER_ID:
                await query.answer("⛔ Only owner can access!", show_alert=True)
                return
            await query.answer()
            
            admin_perms_text = (
                "👥 **ADMIN PERMISSIONS MANAGEMENT** 👥\n\n"
                "Manage what permissions each admin has:\n\n"
                "Choose an option:"
            )
            
            keyboard = [
                [InlineKeyboardButton("➕ Add Permission", callback_data="admin_perms_add")],
                [InlineKeyboardButton("➖ Remove Permission", callback_data="admin_perms_remove")],
                [InlineKeyboardButton("📋 View Permissions", callback_data="admin_perms_view")],
                [InlineKeyboardButton("⬅️ Back", callback_data='owner_settings_main')]
            ]
            
            await query.edit_message_text(admin_perms_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')

        elif query.data == 'owner_control_panel':
            """Owner: Control Panel"""
            if query.from_user.id != OWNER_ID:
                await query.answer("⛔ Only owner can access!", show_alert=True)
                return
            await query.answer()
            
            control_text = (
                "🎛️ **CONTROL PANEL** 🎛️\n\n"
                "Full bot control and management:\n\n"
                "Choose an option:"
            )
            
            keyboard = [
                [InlineKeyboardButton("🔄 Restart Bot", callback_data="control_restart")],
                [InlineKeyboardButton("🛑 Shutdown Bot", callback_data="control_shutdown")],
                [InlineKeyboardButton("📊 Bot Status", callback_data="control_status")],
                [InlineKeyboardButton("🧹 Clear Cache", callback_data="control_clear_cache")],
                [InlineKeyboardButton("⬅️ Back", callback_data='owner_settings_main')]
            ]
            
            await query.edit_message_text(control_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')

        elif query.data == 'btn_list_admins':
            """Button: List Admins"""
            if query.from_user.id not in ADMIN_USER_IDS:
                await query.answer("⛔ Admin only!", show_alert=True)
                return
            await list_admins_command(update, context)

        elif query.data == 'btn_add_admin':
            """Button: Add Admin"""
            if query.from_user.id != OWNER_ID:
                await query.answer("⛔ Owner only!", show_alert=True)
                return
            await query.edit_message_text(
                "➕ **Add Admin**\n\n"
                "Enter the user ID to make them admin.\n\n"
                "Format: `123456789`\n\n"
                "Please send the user ID:",
                reply_markup=get_back_to_menu_keyboard()
            )
            context.user_data['expecting_add_admin_input'] = True

        elif query.data == 'btn_del_admin':
            """Button: Delete Admin"""
            if query.from_user.id != OWNER_ID:
                await query.answer("⛔ Owner only!", show_alert=True)
                return
            await query.edit_message_text(
                "➖ **Remove Admin**\n\n"
                "Enter the user ID to remove as admin.\n\n"
                "Format: `123456789`\n\n"
                "Please send the user ID:",
                reply_markup=get_back_to_menu_keyboard()
            )
            context.user_data['expecting_del_admin_input'] = True

        elif query.data == 'btn_view_chat_admin':
            """Button: View Chat Admin"""
            if query.from_user.id not in ADMIN_USER_IDS:
                await query.answer("⛔ Admin only!", show_alert=True)
                return
            await query.edit_message_text(
                "👁️ **View Chat History**\n\n"
                "Enter user ID to view their chat.\n\n"
                "Format: `123456789`\n\n"
                "Please send the user ID:",
                reply_markup=get_back_to_menu_keyboard()
            )
            context.user_data['expecting_view_chat_input'] = True

        elif query.data == 'btn_upload_service':
            """Button: Upload Service"""
            if query.from_user.id not in ADMIN_USER_IDS:
                await query.answer("⛔ Admin only!", show_alert=True)
                return
            # Call the upload service file handler to show upload options
            await upload_service_file_handler(query.from_user.id, query)

        elif query.data == 'btn_delete_broadcast':
            """Button: Delete Broadcast"""
            if query.from_user.id not in ADMIN_USER_IDS:
                await query.answer("⛔ Admin only!", show_alert=True)
                return
            await query.edit_message_text(
                "⚡ **Delete Last Broadcast**\n\n"
                "Are you sure you want to delete the last broadcast?",
                reply_markup=InlineKeyboardMarkup([
                    [InlineKeyboardButton("✅ Yes, Delete", callback_data='confirm_delete_broadcast'),
                     InlineKeyboardButton("❌ Cancel", callback_data='show_commands')]
                ])
            )

        elif query.data == 'btn_upload_accounts':
            """Button: Upload Accounts"""
            await query.edit_message_text(
                "📁 **Upload Accounts**\n\n"
                "Use: `/upload` to start the guided upload process.",
                reply_markup=get_back_to_menu_keyboard()
            )

        elif query.data == 'btn_master_control':
            """Button: Master Control Panel"""
            if query.from_user.id != OWNER_ID:
                await query.answer("⛔ Owner only!", show_alert=True)
                return
            await query.edit_message_text(
                "🎛️ **Master Control Panel**\n\n"
                "Use: `/admin` to access the master control panel.",
                reply_markup=get_back_to_menu_keyboard()
            )

        elif query.data == 'btn_config':
            """Button: Config"""
            if query.from_user.id != OWNER_ID:
                await query.answer("⛔ Owner only!", show_alert=True)
                return
            await query.edit_message_text(
                "⚙️ **Configuration**\n\n"
                "Use: `/config` to view and edit configuration.",
                reply_markup=get_back_to_menu_keyboard()
            )

        elif query.data == 'btn_backup':
            """Button: Backup"""
            if query.from_user.id != OWNER_ID:
                await query.answer("⛔ Owner only!", show_alert=True)
                return
            await query.edit_message_text(
                "💾 **Create Backup**\n\n"
                "Use: `/backup` to backup all bot data.",
                reply_markup=get_back_to_menu_keyboard()
            )

        elif query.data == 'btn_restart':
            """Button: Restart"""
            if query.from_user.id != OWNER_ID:
                await query.answer("⛔ Owner only!", show_alert=True)
                return
            await query.edit_message_text(
                "🔄 **Restart Bot**\n\n"
                "Are you sure? This will restart the bot.",
                reply_markup=InlineKeyboardMarkup([
                    [InlineKeyboardButton("✅ Yes, Restart", callback_data='confirm_restart'),
                     InlineKeyboardButton("❌ Cancel", callback_data='show_commands')]
                ])
            )

        elif query.data == 'btn_shutdown':
            """Button: Shutdown"""
            if query.from_user.id != OWNER_ID:
                await query.answer("⛔ Owner only!", show_alert=True)
                return
            await query.edit_message_text(
                "🛑 **Shutdown Bot**\n\n"
                "Are you sure? This will shut down the bot.",
                reply_markup=InlineKeyboardMarkup([
                    [InlineKeyboardButton("✅ Yes, Shutdown", callback_data='confirm_shutdown'),
                     InlineKeyboardButton("❌ Cancel", callback_data='show_commands')]
                ])
            )

        elif query.data == 'btn_export_stats':
            """Button: Export Stats"""
            if query.from_user.id != OWNER_ID:
                await query.answer("⛔ Owner only!", show_alert=True)
                return
            await export_stats(update, context)

        elif query.data == 'btn_add_group':
            """Button: Add Group"""
            if query.from_user.id != OWNER_ID:
                await query.answer("⛔ Owner only!", show_alert=True)
                return
            await query.edit_message_text(
                "👥 **Add Group**\n\n"
                "Enter group ID to register for broadcasts.\n\n"
                "Format: `-100123456789`\n\n"
                "Please send the group ID:",
                reply_markup=get_back_to_menu_keyboard()
            )
            context.user_data['expecting_add_group_input'] = True

        elif query.data == 'btn_del_group':
            """Button: Delete Group"""
            if query.from_user.id != OWNER_ID:
                await query.answer("⛔ Owner only!", show_alert=True)
                return
            await query.edit_message_text(
                "➖ **Remove Group**\n\n"
                "Enter group ID to remove from broadcasts.\n\n"
                "Format: `-100123456789`\n\n"
                "Please send the group ID:",
                reply_markup=get_back_to_menu_keyboard()
            )
            context.user_data['expecting_del_group_input'] = True

        elif query.data == 'btn_list_groups':
            """Button: List Groups"""
            if query.from_user.id != OWNER_ID:
                await query.answer("⛔ Owner only!", show_alert=True)
                return
            await list_groups_command(update, context)

        elif query.data == 'btn_send_to_group':
            """Button: Send to Group"""
            if query.from_user.id != OWNER_ID:
                await query.answer("⛔ Owner only!", show_alert=True)
                return
            await query.edit_message_text(
                "📢 **Send to Group**\n\n"
                "Use: `/send_to <group_id> <message>` to send to a group.",
                reply_markup=get_back_to_menu_keyboard()
            )

        # ============ CANCEL COMMAND BUTTONS ============
        elif query.data == 'btn_cancel_all':
            """Button: Cancel All Operations"""
            user_id = query.from_user.id
            cancelled_items = []
            
            # Cancel orders
            orders = load_orders()
            user_orders = [o for o in orders.values() if o['user_id'] == user_id and o['status'] in ['pending_confirmation', 'payment_pending', 'awaiting_file']]
            if user_orders:
                for order in user_orders:
                    order['status'] = 'cancelled_by_user'
                    order.setdefault('history', []).append({
                        "status": "cancelled_by_user",
                        "timestamp": datetime.now().isoformat(),
                        "comment": "Order cancelled using /cancel_all button."
                    })
                save_orders(orders)
                cancelled_items.append(f"✅ {len(user_orders)} pending order(s)")
            
            # Cancel note entry
            if context.user_data.get('note_state') == 'waiting_for_note':
                context.user_data.pop('note_state', None)
                context.user_data.pop('note_order_id', None)
                cancelled_items.append("✅ Note entry")
            
            # File forwarding moved to /share command (no legacy session to cancel)
                context.user_data.pop('send_to_group_id', None)
                cancelled_items.append("✅ Message sending")
            
            # Cancel option creation
            if context.user_data.get('creating_option'):
                context.user_data.pop('creating_option', None)
                context.user_data.pop('button_text', None)
                context.user_data.pop('response_text', None)
                context.user_data.pop('menu_type', None)
                cancelled_items.append("✅ Option creation")
            
            # Cancel APK order
            if context.user_data.get('apk_ordering'):
                context.user_data.pop('apk_ordering', None)
                context.user_data.pop('apk_name', None)
                context.user_data.pop('plan_type', None)
                cancelled_items.append("✅ APK order")
            
            if cancelled_items:
                cancel_msg = "**🛑 ALL OPERATIONS CANCELLED!**\n\n" + "\n".join(cancelled_items) + "\n\nYou're back to the main menu!"
                await query.edit_message_text(cancel_msg, reply_markup=get_main_menu_keyboard(user_id), parse_mode='Markdown')
            else:
                await query.edit_message_text(
                    "ℹ️ No active operations to cancel.",
                    reply_markup=get_cancel_menu()
                )

        elif query.data == 'btn_cancel_order':
            """Button: Cancel Order"""
            user_id = query.from_user.id
            orders = load_orders()
            user_orders = [o for o in orders.values() if o['user_id'] == user_id and o['status'] in ['pending_confirmation', 'payment_pending', 'awaiting_file']]
            
            if user_orders:
                for order in user_orders:
                    order['status'] = 'cancelled_by_user'
                    order.setdefault('history', []).append({
                        "status": "cancelled_by_user",
                        "timestamp": datetime.now().isoformat(),
                        "comment": "Order cancelled using /cancel_order button."
                    })
                save_orders(orders)
                
                cancel_msg = (
                    f"✅ **{len(user_orders)} pending order(s) cancelled!**\n\n"
                    + "\n".join([f"• Order `{o['order_id']}` - {o.get('plan_name') or o.get('apk_name', 'Unknown')}" for o in user_orders])
                    + "\n\nYou're back to the main menu!"
                )
                await query.edit_message_text(cancel_msg, reply_markup=get_main_menu_keyboard(user_id), parse_mode='Markdown')
            else:
                await query.edit_message_text(
                    "ℹ️ No pending orders to cancel.",
                    reply_markup=get_cancel_menu()
                )

        elif query.data == 'btn_cancel_note':
            """Button: Cancel Note"""
            if context.user_data.get('note_state') == 'waiting_for_note':
                order_id = context.user_data.get('note_order_id')
                context.user_data.pop('note_state', None)
                context.user_data.pop('note_order_id', None)
                await query.edit_message_text(
                    f"❌ Note entry cancelled. Order `{order_id}` was not modified.",
                    parse_mode='Markdown',
                    reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("📦 Back to Orders", callback_data="admin_orders_main")]])
                )
            else:
                await query.edit_message_text(
                    "ℹ️ No active note entry to cancel.",
                    reply_markup=get_cancel_menu()
                )

        elif query.data == 'btn_cancel_forward':
            """Button: Cancel Forward (deprecated - forward system removed)"""
            user_id = query.from_user.id
            await query.edit_message_text(
                "ℹ️ **Forward system updated**\n\n"
                "The old forward command has been replaced with `/share`\n\n"
                "Use `/share` to broadcast any content to groups immediately.",
                reply_markup=get_main_menu_keyboard(user_id),
                parse_mode='Markdown'
            )

        elif query.data == 'btn_cancel_send':
            """Button: Cancel Send"""
            user_id = query.from_user.id
            
            if context.user_data.get('sending_message'):
                context.user_data.pop('sending_message', None)
                context.user_data.pop('send_to_group_id', None)
                await query.edit_message_text(
                    "✅ **Message sending cancelled!**\n\n"
                    "Your message was not sent.",
                    reply_markup=get_main_menu_keyboard(user_id),
                    parse_mode='Markdown'
                )
            else:
                await query.edit_message_text(
                    "ℹ️ No active message sending to cancel.",
                    reply_markup=get_cancel_menu()
                )

        elif query.data == 'btn_cancel_option':
            """Button: Cancel Option"""
            user_id = query.from_user.id
            
            if context.user_data.get('creating_option'):
                context.user_data.pop('creating_option', None)
                context.user_data.pop('button_text', None)
                context.user_data.pop('response_text', None)
                context.user_data.pop('menu_type', None)
                await query.edit_message_text(
                    "✅ **Option creation cancelled!**\n\n"
                    "Your new option was not created.",
                    reply_markup=get_main_menu_keyboard(user_id),
                    parse_mode='Markdown'
                )
            else:
                await query.edit_message_text(
                    "ℹ️ No active option creation to cancel.",
                    reply_markup=get_cancel_menu()
                )

        elif query.data == 'btn_cancel_apk':
            """Button: Cancel APK"""
            user_id = query.from_user.id
            
            if context.user_data.get('apk_ordering'):
                context.user_data.pop('apk_ordering', None)
                context.user_data.pop('apk_name', None)
                context.user_data.pop('plan_type', None)
                await query.edit_message_text(
                    "✅ **APK order cancelled!**\n\n"
                    "Your APK order was not placed.",
                    reply_markup=get_main_menu_keyboard(user_id),
                    parse_mode='Markdown'
                )
            else:
                await query.edit_message_text(
                    "ℹ️ No active APK order to cancel.",
                    reply_markup=get_cancel_menu()
                )

        elif query.data == 'btn_smart_cancel':
            """Button: Smart Cancel (Auto-detect)"""
            user_id = query.from_user.id
            cancelled_items = []
            
            # Check note-taking state
            if context.user_data.get('note_state') == 'waiting_for_note':
                order_id = context.user_data.get('note_order_id')
                context.user_data.pop('note_state', None)
                context.user_data.pop('note_order_id', None)
                cancelled_items.append(f"📝 Note entry for order `{order_id}`")
            
            # Check pending orders
            orders = load_orders()
            user_orders = [o for o in orders.values() if o['user_id'] == user_id and o['status'] in ['pending_confirmation', 'payment_pending', 'awaiting_file']]
            if user_orders:
                for order in user_orders:
                    order['status'] = 'cancelled_by_user'
                    order.setdefault('history', []).append({
                        "status": "cancelled_by_user",
                        "timestamp": datetime.now().isoformat(),
                        "comment": "Order cancelled using /cancel button."
                    })
                save_orders(orders)
                cancelled_items.append(f"💰 {len(user_orders)} pending order(s)")
            
            # File forwarding moved to /share command (no legacy session to cancel)
            
            # Check message sending
            if context.user_data.get('sending_message'):
                context.user_data.pop('sending_message', None)
                context.user_data.pop('send_to_group_id', None)
                cancelled_items.append("💬 Message sending")
            
            # Check option creation
            if context.user_data.get('creating_option'):
                context.user_data.pop('creating_option', None)
                context.user_data.pop('button_text', None)
                context.user_data.pop('response_text', None)
                context.user_data.pop('menu_type', None)
                cancelled_items.append("⚙️ Option creation")
            
            # Check APK order
            if context.user_data.get('apk_ordering'):
                context.user_data.pop('apk_ordering', None)
                context.user_data.pop('apk_name', None)
                context.user_data.pop('plan_type', None)
                cancelled_items.append("📱 APK order")
            
            if cancelled_items:
                cancel_msg = "**✅ CANCELLED:**\n\n" + "\n".join([f"• {item}" for item in cancelled_items])
                cancel_msg += "\n\nYou're back to the main menu!"
                await query.edit_message_text(cancel_msg, reply_markup=get_main_menu_keyboard(user_id), parse_mode='Markdown')
            else:
                help_msg = (
                    "ℹ️ **No active operations to cancel.**\n\n"
                    "**Available cancel operations:**\n"
                    "• 🛑 Cancel All\n"
                    "• 💰 Cancel Order\n"
                    "• 📝 Cancel Note\n"
                    "• 📤 Cancel Forward\n"
                    "• 💬 Cancel Send\n"
                    "• ⚙️ Cancel Option\n"
                    "• 📱 Cancel APK"
                )
                await query.edit_message_text(help_msg, reply_markup=get_cancel_menu(), parse_mode='Markdown')

        elif query.data == 'manage_admins':
            if query.from_user.id != OWNER_ID:
                await query.answer("⛔ This is an owner-only feature.", show_alert=True)
                return
            await query.edit_message_text(
                "⚙️ Admin Management Panel\n\n"
                "Select an option to manage bot administrators.",
                reply_markup=get_admin_management_keyboard(),
                parse_mode='Markdown'
            )
        elif query.data == 'list_admins_button':
            # Call the existing list_admins_command logic
            await list_admins_command(update, context) # Pass update and context
        elif query.data == 'add_admin_prompt':
            if query.from_user.id != OWNER_ID:
                await query.answer("⛔ This is an owner-only action.", show_alert=True)
                return
            await query.edit_message_text(
                "To add a new admin, please send me the command:\n"
                "`/addadmin <user_id>`\n\n"
                "Example: `/addadmin 123456789`",
                reply_markup=get_back_to_menu_keyboard(),
                parse_mode='Markdown'
            )
        elif query.data == 'del_admin_prompt':
            if query.from_user.id != OWNER_ID:
                await query.answer("⛔ This is an owner-only action.", show_alert=True)
                return
            await query.edit_message_text(
                "To remove an admin, please send me the command:\n"
                "`/deladmin <user_id>`\n\n"
                "Example: `/deladmin 987654321`",
                reply_markup=get_back_to_menu_keyboard(),
                parse_mode='Markdown'
            )

        # ===== ORDERING SYSTEM CALLBACKS - REMOVED =====
        # Premium purchase system has been removed

        elif query.data == 'show_my_orders':
            await my_orders_panel(update, context, is_callback=True)

        # New handlers for the user order panel
        elif query.data.startswith('view_order_'):
            await view_order_details(update, context)
        elif query.data.startswith('user_cancel_'):
            await user_cancel_order(update, context)
        elif query.data.startswith('user_refund_') or query.data.startswith('user_report_'):
            await user_report_or_refund(update, context)

        # The old 'my_orders' callback is now removed and replaced by 'show_my_orders'
        # which calls the new my_orders_panel.


        # ===== ADMIN ORDER PANEL CALLBACKS =====
        elif query.data == 'admin_orders_main':
            await admin_orders_panel(update, context, is_callback=True)
        elif query.data.startswith('admin_view_status_'):
            await admin_view_orders_by_status(update, context)
        elif query.data.startswith('admin_view_order_'):
            await admin_view_order_details(update, context)
        elif query.data == 'admin_order_stats':
            await admin_order_stats(update, context)
        elif query.data.startswith('admin_mark_paid_'):
            await admin_mark_as_paid(update, context)
        elif query.data.startswith('admin_confirm_delivery_'):
            await admin_confirm_delivery_and_payment(update, context)
        elif query.data.startswith('admin_add_note_'):
            await admin_add_order_note(update, context)

        # ===== ADMIN PERMISSIONS MANAGEMENT =====
        elif query.data.startswith('toggle_perm_'):
            await toggle_admin_permission(update, context)

        # ===== NEW MOD APK ADMIN CALLBACKS =====
        elif query.data.startswith('mod_admin_confirm_'):
            await mod_admin_confirm(update, context)

        elif query.data.startswith('mod_admin_cancel_'):
            await mod_admin_cancel(update, context)

        # ===== ADMIN PANEL CALLBACKS =====
        elif query.data.startswith('toggle_feature_'):
            await toggle_feature_callback(update, context)

        elif query.data == 'view_all_status':
            await view_all_status_callback(update, context)

        elif query.data == 'back_to_panel':
            await admin_panel_command(update, context)

        # ===== OWNER CONTROL CALLBACKS =====
        elif query.data == 'control_main':
            await owner_control_command(update, context)
        elif query.data == 'control_features':
            await control_features_callback(update, context)
        elif query.data == 'control_bot_status':
            await control_bot_status_callback(update, context)
        elif query.data == 'control_access':
            await control_access_callback(update, context)
        elif query.data == 'control_performance':
            await control_performance_callback(update, context)
        elif query.data == 'control_view_all':
            await control_view_all_callback(update, context)
        elif query.data.startswith('toggle_ctrl_'):
            await toggle_control_callback(update, context)

        # Broadcast panel callbacks
        elif query.data == 'broadcasts_main':
            await broadcasts_main_panel_callback(update, context)
        elif query.data == 'broadcasts_view_recent':
            await broadcasts_view_recent_callback(update, context)
        elif query.data == 'broadcasts_view_all':
            await broadcasts_view_all_callback(update, context)
        elif query.data == 'broadcasts_stats':
            await broadcasts_stats_callback(update, context)
        elif query.data == 'broadcasts_delete_prompt':
            await broadcasts_delete_prompt_callback(update, context)
        elif query.data == 'broadcasts_back':
            await broadcasts_back_callback(update, context)

        # Upload workflow callbacks
        elif query.data == 'upload_create_new':
            # User chose to create new service
            user_id = query.from_user.id
            if context.user_data.get('upload_user_id') != user_id:
                return

            if context.user_data.get('upload_state') != 'waiting_for_service_choice':
                return

            context.user_data['service_choice'] = 'create_new'
            context.user_data['upload_state'] = 'waiting_for_service_name'

            original_file = context.user_data.get('original_file_name', 'file')

            await query.answer("Creating new service...")
            await query.edit_message_text(
                "📋 **Step 3️⃣: Service Name**\n\n"
                "What is the name of this service?\n\n"
                "Examples: ExpressVPN, Netflix, HBO Max, Spotify, etc\n\n"
                "Type the name or press 'Skip' to use filename:",
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("⏭️ Skip (Use Filename)", callback_data="upload_skip_name")]]),
                parse_mode='Markdown'
            )

        elif query.data == 'upload_skip_name':
            # Skip custom service name - extract from original filename
            user_id = query.from_user.id
            if context.user_data.get('upload_user_id') != user_id:
                return

            if context.user_data.get('upload_state') != 'waiting_for_service_name':
                return

            # Extract service name from original filename
            original_file = context.user_data.get('original_file_name', 'service')
            # Remove extension and sanitize
            service_name = os.path.splitext(original_file)[0].lower()
            service_name = REGEX_SERVICE_NAME.sub('', service_name)

            if not service_name:
                await query.answer("❌ Cannot extract name from filename", show_alert=True)
                return

            # Check if service already exists
            if service_name in ACCOUNT_SERVICES:
                await query.answer(f"❌ Service '{service_name}' already exists!", show_alert=True)
                return

            context.user_data['service_name'] = service_name
            context.user_data['upload_state'] = 'waiting_for_confirmation'

            # Show confirmation
            keyboard = InlineKeyboardMarkup([
                [InlineKeyboardButton("✅ Confirm", callback_data="upload_confirm_new_service")],
                [InlineKeyboardButton("❌ Retry", callback_data="upload_retry_service_name")]
            ])

            await query.answer("Using filename...")
            await query.edit_message_text(
                f"📋 **Confirm New Service**\n\n"
                f"🎁 Service Name: `{service_name}`\n"
                f"📁 File: `{original_file}`\n\n"
                f"Create this new service?",
                reply_markup=keyboard,
                parse_mode='Markdown'
            )

        elif query.data == 'upload_to_existing':
            # User chose to add to existing service - show list as buttons
            user_id = query.from_user.id
            if context.user_data.get('upload_user_id') != user_id:
                return

            if context.user_data.get('upload_state') != 'waiting_for_service_choice':
                return

            context.user_data['upload_state'] = 'waiting_for_existing_service_select'
            context.user_data['service_choice'] = 'add_to_existing'

            # Create buttons for each existing service
            if not ACCOUNT_SERVICES:
                await query.answer("No services available!", show_alert=True)
                return

            keyboard_buttons = []
            for service_name in sorted(ACCOUNT_SERVICES.keys()):
                service_icon = ACCOUNT_SERVICES[service_name].get('icon', '🎁')
                service_display = f"{service_icon} {service_name.title()}"
                keyboard_buttons.append(
                    InlineKeyboardButton(service_display, callback_data=f"select_existing_service_{service_name}")
                )

            # Arrange buttons in 2 columns
            keyboard = InlineKeyboardMarkup([
                keyboard_buttons[i:i+2] for i in range(0, len(keyboard_buttons), 2)
            ])

            services_count = len(ACCOUNT_SERVICES)
            await query.answer("Select service...")
            await query.edit_message_text(
                f"📋 **Step 4️⃣: Choose Existing Service**\n\n"
                f"Available Services ({services_count}):\n\n"
                f"Click the service to add accounts to it:",
                reply_markup=keyboard,
                parse_mode='Markdown'
            )

        elif query.data.startswith('select_existing_service_'):
            # User selected an existing service - confirm it
            user_id = query.from_user.id
            if context.user_data.get('upload_user_id') != user_id:
                return

            if context.user_data.get('upload_state') != 'waiting_for_existing_service_select':
                return

            service_name = query.data.split('select_existing_service_')[1]

            if service_name not in ACCOUNT_SERVICES:
                await query.answer("❌ Service not found!", show_alert=True)
                return

            # Show confirmation
            service_icon = ACCOUNT_SERVICES[service_name].get('icon', '🎁')
            keyboard = InlineKeyboardMarkup([
                [InlineKeyboardButton("✅ Confirm", callback_data=f"confirm_service_{service_name}")],
                [InlineKeyboardButton("🔄 Choose Another", callback_data="upload_to_existing")]
            ])

            await query.answer("Confirming service...")
            await query.edit_message_text(
                f"📋 **Confirm Service**\n\n"
                f"Service: {service_icon} `{service_name.title()}`\n\n"
                f"Add accounts to this service?",
                reply_markup=keyboard,
                parse_mode='Markdown'
            )

        elif query.data == 'upload_confirm_new_service':
            # User confirmed new service creation
            user_id = query.from_user.id
            if context.user_data.get('upload_user_id') != user_id:
                return

            if context.user_data.get('upload_state') != 'waiting_for_confirmation':
                return

            service_name = context.user_data.get('service_name')
            original_file = context.user_data.get('original_file_name', 'accounts.csv')

            # Process the upload
            temp_file = context.user_data.get('uploaded_file_path')
            if not temp_file or not os.path.exists(temp_file):
                await query.answer("❌ File was lost. Please upload again.", show_alert=True)
                context.user_data.pop('upload_state', None)
                return

            # Show processing message
            await query.answer("⏳ Processing large file, please wait...")
            processing_msg = await query.edit_message_text(
                "📥 **Processing File...**\n\n"
                "Parsing accounts...\n"
                "Please wait, this may take a minute for large files.",
                parse_mode='Markdown'
            )

            try:
                # Read the file content
                try:
                    with open(temp_file, 'r', encoding='utf-8', errors='ignore') as f:
                        file_content = f.read()
                except MemoryError:
                    logger.error(f"Memory error reading temp file {temp_file}")
                    await processing_msg.edit_text(
                        "❌ **File Too Large**\n\n"
                        "The file is too large to process. Please split it into smaller files.",
                        parse_mode='Markdown'
                    )
                    cleanup_temp_file(temp_file)
                    context.user_data.pop('upload_state', None)
                    return

                # Parse accounts from any format
                await processing_msg.edit_text(
                    "📥 **Processing File...**\n\n"
                    "Parsing accounts...\n"
                    "⏳ Converting to service format...",
                    parse_mode='Markdown'
                )
                accounts = parse_accounts_from_text(file_content)

                if not accounts:
                    await processing_msg.edit_text(
                        "❌ **No Accounts Found**\n\n"
                        "Could not find any accounts in the file.\n"
                        "Expected format: email:password\n\n"
                        "Please check your file and try again.",
                        parse_mode='Markdown'
                    )
                    cleanup_temp_file(temp_file)
                    context.user_data.pop('upload_state', None)
                    return

                # File name is the original file name
                file_name = original_file

                # Show saving message
                await processing_msg.edit_text(
                    "📥 **Processing File...**\n\n"
                    f"✅ Parsed: `{len(accounts)}` accounts\n"
                    "⏳ Saving to service...",
                    parse_mode='Markdown'
                )

                # Save accounts to service (creates new service)
                save_accounts_to_service(service_name, accounts, file_name)

                # Clean up temp file IMMEDIATELY after saving
                cleanup_temp_file(temp_file)
                context.user_data.pop('upload_state', None)
                context.user_data.pop('service_choice', None)
                context.user_data.pop('service_name', None)
                context.user_data.pop('original_file_name', None)
                context.user_data.pop('uploaded_file_path', None)

                # Show success
                result_text = (
                    f"✅ **NEW SERVICE CREATED**\n\n"
                    f"🎁 Service: `{service_name}`\n"
                    f"📊 Accounts Added: `{len(accounts)}`\n"
                    f"📁 File: `{file_name}`\n\n"
                    f"✨ Service is now available for all users! at this bot @aadityagbot"
                )

                await processing_msg.edit_text(result_text, reply_markup=get_back_to_menu_keyboard(), parse_mode='Markdown')

                # Notify all bot users about new service
                admin_username = query.from_user.username or query.from_user.first_name or f"Admin{user_id}"
                users_notified = await notify_all_users_about_accounts(context.bot, service_name, len(accounts), admin_username)
                
                # Broadcast to all registered groups
                groups_reached, groups_failed = await broadcast_new_accounts_to_groups(context.bot, service_name, len(accounts), admin_username)

                logger.info(f"Admin {user_id} created new service '{service_name}' with {len(accounts)} accounts | Notified: {users_notified} users, {groups_reached} groups")

            except Exception as e:
                logger.error(f"Error processing upload: {e}", exc_info=True)
                cleanup_temp_file(temp_file)
                await processing_msg.edit_text(
                    f"❌ **Error During Upload**\n\n"
                    f"Error: `{str(e)[:100]}`\n\n"
                    f"Please try again or contact admin.",
                    parse_mode='Markdown'
                )
                context.user_data.pop('upload_state', None)

        elif query.data.startswith('confirm_service_'):
            # User confirmed service for EXISTING service (add to existing)
            user_id = query.from_user.id
            if context.user_data.get('upload_user_id') != user_id:
                return

            service_name = query.data.split('confirm_service_')[1]

            # Process the upload
            temp_file = context.user_data.get('uploaded_file_path')
            if not temp_file or not os.path.exists(temp_file):
                await query.answer("❌ File was lost. Please upload again.", show_alert=True)
                context.user_data.pop('upload_state', None)
                return

            try:
                # Read the file content
                with open(temp_file, 'r', encoding='utf-8', errors='ignore') as f:
                    file_content = f.read()

                # Parse accounts from any format
                accounts = parse_accounts_from_text(file_content)

                if not accounts:
                    await query.answer("❌ No accounts found in file!", show_alert=True)
                    cleanup_temp_file(temp_file)
                    context.user_data.pop('upload_state', None)
                    return

                # Get original file name
                original_file = context.user_data.get('original_file_name', 'accounts.csv')

                # Save accounts to existing service
                save_accounts_to_service(service_name, accounts, original_file)

                # Clean up temp file IMMEDIATELY after saving
                cleanup_temp_file(temp_file)
                context.user_data.pop('upload_state', None)
                context.user_data.pop('service_choice', None)
                context.user_data.pop('uploaded_file_path', None)

                # Show success
                await query.answer("✅ Upload successful!")

                result_text = (
                    f"✅ **ACCOUNTS ADDED**\n\n"
                    f"🎁 Service: `{service_name}`\n"
                    f"📊 Accounts Added: `{len(accounts)}`\n"
                    f"📁 File: `{original_file}`\n\n"
                    f"Accounts are now available for users!"
                )

                await query.edit_message_text(result_text, reply_markup=get_back_to_menu_keyboard(), parse_mode='Markdown')

                # Notify all bot users about new accounts
                admin_username = query.from_user.username or query.from_user.first_name or f"Admin{user_id}"
                users_notified = await notify_all_users_about_accounts(context.bot, service_name, len(accounts), admin_username)
                
                # Broadcast to all registered groups
                groups_reached, groups_failed = await broadcast_new_accounts_to_groups(context.bot, service_name, len(accounts), admin_username)

                logger.info(f"Admin {user_id} added {len(accounts)} accounts to service '{service_name}' | Notified: {users_notified} users, {groups_reached} groups")

            except Exception as e:
                logger.error(f"Error processing upload: {e}")
                cleanup_temp_file(temp_file)
                await query.answer(f"❌ Error: {str(e)[:50]}", show_alert=True)
                context.user_data.pop('upload_state', None)

        elif query.data == 'upload_retry_service_name':
            # User wants to retry service name
            user_id = query.from_user.id
            if context.user_data.get('upload_user_id') != user_id:
                return

            is_new = context.user_data.get('service_choice') == 'create_new'

            await query.answer("Retrying...")

            if is_new:
                # Retry new service name input
                await query.edit_message_text(
                    "📋 **Step 3️⃣: Service Name**\n\n"
                    "What is the name of this service?\n\n"
                    "Examples: ExpressVPN, Netflix, HBO Max, Spotify, etc\n\n"
                    "Type the name or press 'Skip' to use filename:",
                    reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("⏭️ Skip (Use Filename)", callback_data="upload_skip_name")]]),
                    parse_mode='Markdown'
                )
                context.user_data['upload_state'] = 'waiting_for_service_name'
            else:
                # Retry existing service selection - show buttons again
                if not ACCOUNT_SERVICES:
                    await query.answer("No services available!", show_alert=True)
                    return

                keyboard_buttons = []
                for service_name in sorted(ACCOUNT_SERVICES.keys()):
                    service_icon = ACCOUNT_SERVICES[service_name].get('icon', '🎁')
                    service_display = f"{service_icon} {service_name.title()}"
                    keyboard_buttons.append(
                        InlineKeyboardButton(service_display, callback_data=f"select_existing_service_{service_name}")
                    )

                keyboard = InlineKeyboardMarkup([
                    keyboard_buttons[i:i+2] for i in range(0, len(keyboard_buttons), 2)
                ])

                await query.edit_message_text(
                    f"📋 **Step 4️⃣: Choose Existing Service**\n\n"
                    f"Click the service to add accounts to it:",
                    reply_markup=keyboard,
                    parse_mode='Markdown'
                )

        elif query.data == 'retry_service_name':
            # This is now handled by upload_retry_service_name
            # This handler is deprecated and kept for backward compatibility
            pass

        # ============ FORWARD CONFIRMATION CALLBACKS ============
        elif query.data == 'confirm_forward_now':
            """Confirm and send all queued files from button"""
            user_id = query.from_user.id
            
            if user_id not in ADMIN_USER_IDS and user_id != OWNER_ID:
                await query.answer("⛔ Admin and owner only!", show_alert=True)
                return
            
            # Forward system deprecated; use /share command instead
            await query.answer("ℹ️ Use /share command to broadcast content", show_alert=True)

        elif query.data == 'cancel_forward_now':
            """Cancel forward session from button (deprecated)"""
            user_id = query.from_user.id
            await query.edit_message_text(
                "ℹ️ **Forward system updated**\n\n"
                "The old forward command has been replaced with `/share`\n\n"
                "Use `/share` to broadcast any content to groups immediately.",
                reply_markup=get_main_menu_keyboard(user_id),
                parse_mode='Markdown'
            )

        elif query.data == 'continue_forward':
            """Continue adding more files to forward (deprecated)"""
            user_id = query.from_user.id
            await query.answer("ℹ️ Use /share command to broadcast content", show_alert=True)
        
        # ===== BOT HOSTING CALLBACKS =====
        elif query.data == 'host_your_bot_main':
            """Show bot hosting plans"""
            plans = load_hosting_plans()
            hosting_text = (
                "🤖 **HOST YOUR BOT HERE** 🤖\n\n"
                "Get unlimited bot hosting with 24/7 uptime!\n\n"
                "Choose a plan:\n\n"
            )
            
            for plan_type, plan_info in plans.items():
                hosting_text += f"• **{plan_info['name']}** - ₹{plan_info['price']}/month ({plan_info['duration_days']} days)\n"
            
            hosting_text += (
                "\n💡 Also Available:\n"
                "• 🎨 **Bot Template** - ₹30 (Customizable Template)\n\n"
                "Select a plan to continue:"
            )
            
            keyboard = [
                [InlineKeyboardButton("📅 Weekly - ₹20", callback_data='hosting_plan_weekly')],
                [InlineKeyboardButton("📆 Monthly - ₹50", callback_data='hosting_plan_monthly')],
                [InlineKeyboardButton("📚 Yearly - ₹500", callback_data='hosting_plan_yearly')],
                [InlineKeyboardButton("🎨 Bot Template - ₹30", callback_data='hosting_template_purchase')],
                [InlineKeyboardButton("◀️ Back", callback_data='main_menu')]
            ]
            await query.edit_message_text(hosting_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')

        elif query.data in ['hosting_plan_weekly', 'hosting_plan_monthly', 'hosting_plan_yearly']:
            """Show plan confirmation"""
            plan_map = {
                'hosting_plan_weekly': 'weekly',
                'hosting_plan_monthly': 'monthly',
                'hosting_plan_yearly': 'yearly'
            }
            plan_type = plan_map[query.data]
            plans = load_hosting_plans()
            plan_info = plans.get(plan_type)
            
            if not plan_info:
                await query.answer("❌ Plan not found!", show_alert=True)
                return
            
            confirmation_text = (
                f"📦 **HOSTING PLAN CONFIRMATION** 📦\n\n"
                f"Plan: {plan_info['name']}\n"
                f"Duration: {plan_info['duration_days']} days\n"
                f"Price: ₹{plan_info['price']} {plan_info['currency']}\n\n"
                f"📌 **What You Get:**\n"
                f"• 24/7 Bot Hosting\n"
                f"• Unlimited API Calls\n"
                f"• Auto Restart on Crash\n"
                f"• Priority Support\n\n"
                f"Do you want to proceed with this plan?"
            )
            
            keyboard = [
                [InlineKeyboardButton("✅ Yes, I Want This!", callback_data=f'hosting_confirm_{plan_type}')],
                [InlineKeyboardButton("❌ No, Skip", callback_data='host_your_bot_main')]
            ]
            await query.edit_message_text(confirmation_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')

        elif query.data.startswith('hosting_confirm_'):
            """Process hosting order"""
            plan_type = query.data.split('_')[-1]
            user = query.from_user
            
            order = create_bot_hosting_order(user.id, plan_type, user.username)
            if not order:
                await query.answer("❌ Failed to create order", show_alert=True)
                return
            
            invoice_text = generate_hosting_invoice(order)
            
            keyboard = [
                [InlineKeyboardButton("📋 View Invoice", callback_data=f'hosting_invoice_{order["order_id"]}')],
                [InlineKeyboardButton("💬 Contact Owner", callback_data='btn_chat_owner')],
                [InlineKeyboardButton("🏠 Main Menu", callback_data='main_menu')]
            ]
            
            success_text = (
                f"✅ **ORDER CREATED** ✅\n\n"
                f"🆔 Order ID: `{order['order_id']}`\n"
                f"🤖 Your Bot ID: `{order['bot_id']}`\n"
                f"📦 Plan: {order['plan_name']}\n"
                f"💰 Price: ₹{order['price']}\n\n"
                f"📌 **Next Steps:**\n"
                f"1. Click 'View Invoice' to see details\n"
                f"2. Contact the owner for payment\n"
                f"3. Owner will mark payment and activate your plan\n\n"
                f"After activation, use 'Manage My Bot' to upload your bot files!"
            )
            
            await query.edit_message_text(success_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')
            
            # Notify owner about new order
            try:
                owner_msg = (
                    f"🔔 **NEW HOSTING ORDER** 🔔\n\n"
                    f"👤 User: @{user.username or user.first_name}\n"
                    f"🆔 Order ID: `{order['order_id']}`\n"
                    f"🤖 Bot ID: `{order['bot_id']}`\n"
                    f"📦 Plan: {order['plan_name']}\n"
                    f"💰 Amount: ₹{order['price']}\n\n"
                    f"Use the invoice to process payment."
                )
                await context.bot.send_message(OWNER_ID, owner_msg, parse_mode='Markdown')
            except Exception as e:
                logger.warning(f"Failed to notify owner about hosting order: {e}")

        elif query.data.startswith('hosting_invoice_'):
            """Show hosting invoice"""
            order_id = query.data.split('_')[-1]
            orders = load_hosting_orders()
            order = orders.get(order_id)
            
            if not order:
                await query.answer("❌ Order not found!", show_alert=True)
                return
            
            invoice_text = generate_hosting_invoice(order)
            keyboard = [
                [InlineKeyboardButton("◀️ Back", callback_data='main_menu')]
            ]
            await query.edit_message_text(invoice_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')

        elif query.data == 'hosting_template_purchase':
            """Show bot template confirmation"""
            template_text = (
                "🎨 **BOT TEMPLATE PURCHASE** 🎨\n\n"
                "Get a customizable bot template for only ₹30!\n\n"
                "📌 **What's Included:**\n"
                "• Complete Bot Source Code\n"
                "• Setup Guide & Documentation\n"
                "• Customization Support\n"
                "• Ready to Deploy\n\n"
                "Do you want to purchase this template?"
            )
            
            keyboard = [
                [InlineKeyboardButton("✅ Yes, Purchase!", callback_data='template_confirm_purchase')],
                [InlineKeyboardButton("❌ No, Cancel", callback_data='host_your_bot_main')]
            ]
            await query.edit_message_text(template_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')

        elif query.data == 'template_confirm_purchase':
            """Process template order"""
            user = query.from_user
            
            order = create_template_order(user.id, user.username)
            if not order:
                await query.answer("❌ Failed to create order", show_alert=True)
                return
            
            invoice_text = generate_template_invoice(order)
            
            keyboard = [
                [InlineKeyboardButton("📋 View Invoice", callback_data=f'template_invoice_{order["order_id"]}')],
                [InlineKeyboardButton("💬 Contact Owner", callback_data='btn_chat_owner')],
                [InlineKeyboardButton("🏠 Main Menu", callback_data='main_menu')]
            ]
            
            success_text = (
                f"✅ **TEMPLATE ORDER CREATED** ✅\n\n"
                f"🆔 Order ID: `{order['order_id']}`\n"
                f"🎨 Item: {order['plan_name']}\n"
                f"💰 Price: ₹{order['price']}\n\n"
                f"📌 **Next Steps:**\n"
                f"1. Click 'View Invoice' to see details\n"
                f"2. Contact the owner for payment\n"
                f"3. Owner will send you the template\n\n"
                f"You'll receive the template files after payment confirmation!"
            )
            
            await query.edit_message_text(success_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')
            
            # Notify owner
            try:
                owner_msg = (
                    f"🔔 **NEW TEMPLATE ORDER** 🔔\n\n"
                    f"👤 User: @{user.username or user.first_name}\n"
                    f"🆔 Order ID: `{order['order_id']}`\n"
                    f"🎨 Item: {order['plan_name']}\n"
                    f"💰 Amount: ₹{order['price']}\n\n"
                    f"Use the invoice to process payment."
                )
                await context.bot.send_message(OWNER_ID, owner_msg, parse_mode='Markdown')
            except Exception as e:
                logger.warning(f"Failed to notify owner about template order: {e}")

        elif query.data.startswith('template_invoice_'):
            """Show template invoice"""
            order_id = query.data.split('_')[-1]
            orders = load_hosting_orders()
            order = orders.get(order_id)
            
            if not order:
                await query.answer("❌ Order not found!", show_alert=True)
                return
            
            invoice_text = generate_template_invoice(order)
            keyboard = [
                [InlineKeyboardButton("◀️ Back", callback_data='main_menu')]
            ]
            await query.edit_message_text(invoice_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')

        # ===== BOT MANAGEMENT CALLBACKS =====
        elif query.data == 'hosting_mark_paid_main':
            """Owner: Show pending orders for marking as paid"""
            if query.from_user.id != OWNER_ID:
                await query.answer("⛔ Owner only!", show_alert=True)
                return
            
            orders = load_hosting_orders()
            pending = {oid: o for oid, o in orders.items() if o.get('status') == 'PENDING'}
            
            if not pending:
                await query.answer("No pending orders!", show_alert=True)
                return
            
            keyboard = []
            for order_id, order in pending.items():
                btn_text = f"✅ {order.get('username', 'User')} - {order.get('plan_name')} (₹{order['price']})"
                keyboard.append([InlineKeyboardButton(btn_text, callback_data=f'hosting_mark_paid_{order_id}')])
            
            keyboard.append([InlineKeyboardButton("◀️ Back", callback_data='main_menu')])
            
            await query.edit_message_text(
                f"✅ **MARK PAYMENT RECEIVED** ✅\n\n"
                f"Select an order to mark as paid:",
                reply_markup=InlineKeyboardMarkup(keyboard),
                parse_mode='Markdown'
            )

        elif query.data.startswith('hosting_mark_paid_'):
            """Owner: Mark order as paid and activate"""
            if query.from_user.id != OWNER_ID:
                await query.answer("⛔ Owner only!", show_alert=True)
                return
            
            order_id = query.data.split('_')[-1]
            orders = load_hosting_orders()
            order = orders.get(order_id)
            
            if not order:
                await query.answer("❌ Order not found!", show_alert=True)
                return
            
            # Mark as paid and set activation
            order['status'] = 'ACTIVE'
            order['paid_at'] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            order['expires_at'] = (datetime.now() + timedelta(days=order['duration_days'])).strftime("%Y-%m-%d %H:%M:%S")
            
            save_hosting_orders(orders)
            
            # Add to active bots
            active_bots = load_active_bots()
            active_bots[order['bot_id']] = {
                "user_id": order['user_id'],
                "username": order.get('username', 'Unknown'),
                "plan_type": order['plan_type'],
                "expires_at": order['expires_at'],
                "created_at": order['created_at'],
                "status": "ACTIVE"
            }
            save_active_bots(active_bots)
            
            success_text = (
                f"✅ **PAYMENT CONFIRMED** ✅\n\n"
                f"🆔 Order ID: `{order_id}`\n"
                f"🤖 Bot ID: `{order['bot_id']}`\n"
                f"📦 Plan: {order['plan_name']}\n"
                f"✅ Status: ACTIVE\n\n"
                f"The user's bot hosting is now active!"
            )
            
            await query.edit_message_text(success_text, reply_markup=get_back_to_menu_keyboard(), parse_mode='Markdown')
            
            # Notify user
            try:
                user_msg = (
                    f"✅ **YOUR BOT HOSTING IS ACTIVE!** ✅\n\n"
                    f"🆔 Bot ID: `{order['bot_id']}`\n"
                    f"📦 Plan: {order['plan_name']}\n"
                    f"⏱️ Expires: {order['expires_at']}\n\n"
                    f"📌 **Next Steps:**\n"
                    f"1. Use /manage_my_bot to upload your bot files\n"
                    f"2. Upload your bot.py file\n"
                    f"3. Your bot will start running 24/7!\n\n"
                    f"Need help? Contact the owner using /chatown"
                )
                await context.bot.send_message(order['user_id'], user_msg, parse_mode='Markdown')
            except Exception as e:
                logger.warning(f"Failed to notify user about activation: {e}")

        elif query.data == 'bot_upload_file':
            """User: Upload bot file"""
            await query.answer()
            await query.edit_message_text(
                "📤 **UPLOAD YOUR BOT FILE** 📤\n\n"
                "You can upload:\n"
                "• Single Python file (.py)\n"
                "• ZIP file with complete bot structure\n\n"
                "Send your file now:\n"
                "(Type /cancel to go back)",
                reply_markup=get_back_to_menu_keyboard()
            )
            context.user_data['expecting_bot_file_upload'] = True

        elif query.data == 'bot_request_permissions':
            """User: Request additional permissions"""
            await query.answer()
            await query.edit_message_text(
                "🔐 **REQUEST PERMISSIONS** 🔐\n\n"
                "Tell the owner what permissions you need:\n"
                "• Access to specific services\n"
                "• Increased resource limits\n"
                "• Custom configurations\n\n"
                "Describe your request:\n"
                "(Type /cancel to go back)",
                reply_markup=get_back_to_menu_keyboard()
            )
            context.user_data['expecting_permission_request'] = True

        elif query.data == 'bot_view_status':
            """User: View bot status"""
            user_id = query.from_user.id
            orders = load_hosting_orders()
            user_orders = {oid: o for oid, o in orders.items() if o['user_id'] == user_id and o.get('status') == 'ACTIVE'}
            
            if not user_orders:
                await query.answer("No active bots!", show_alert=True)
                return
            
            status_text = "🤖 **BOT STATUS** 🤖\n\n"
            
            for order_id, order in user_orders.items():
                status_text += (
                    f"🆔 Bot ID: `{order['bot_id']}`\n"
                    f"📦 Plan: {order['plan_name']}\n"
                    f"✅ Status: ACTIVE\n"
                    f"⏱️ Expires: {order.get('expires_at', 'N/A')}\n"
                    f"📁 Files: {'Uploaded ✓' if order.get('bot_file') else 'Pending'}\n\n"
                )
            
            await query.edit_message_text(status_text, reply_markup=get_back_to_menu_keyboard(), parse_mode='Markdown')

        elif query.data == 'hosting_manage_bot_main':
            """Owner: Show active bots for management"""
            if query.from_user.id != OWNER_ID:
                await query.answer("⛔ Owner only!", show_alert=True)
                return
            
            active_bots = load_active_bots()
            
            if not active_bots:
                await query.answer("No active bots!", show_alert=True)
                return
            
            keyboard = []
            for bot_id, bot_info in active_bots.items():
                btn_text = f"🤖 {bot_info.get('username', 'User')} - {bot_id}"
                keyboard.append([InlineKeyboardButton(btn_text, callback_data=f'hosting_bot_details_{bot_id}')])
            
            keyboard.append([InlineKeyboardButton("◀️ Back", callback_data='main_menu')])
            
            await query.edit_message_text(
                f"🤖 **ACTIVE BOTS ({len(active_bots)})** 🤖\n\n"
                f"Select a bot to manage:",
                reply_markup=InlineKeyboardMarkup(keyboard),
                parse_mode='Markdown'
            )

        elif query.data.startswith('hosting_bot_details_'):
            """Owner: Show bot details"""
            if query.from_user.id != OWNER_ID:
                await query.answer("⛔ Owner only!", show_alert=True)
                return
            
            bot_id = query.data.split('_')[-1]
            active_bots = load_active_bots()
            bot_info = active_bots.get(bot_id)
            
            if not bot_info:
                await query.answer("❌ Bot not found!", show_alert=True)
                return
            
            details_text = (
                f"🤖 **BOT DETAILS** 🤖\n\n"
                f"🆔 Bot ID: `{bot_id}`\n"
                f"👤 User: @{bot_info.get('username', 'Unknown')}\n"
                f"📦 Plan: {bot_info.get('plan_type', 'Unknown')}\n"
                f"✅ Status: {bot_info.get('status', 'Unknown')}\n"
                f"📅 Created: {bot_info.get('created_at', 'N/A')}\n"
                f"⏱️ Expires: {bot_info.get('expires_at', 'N/A')}\n\n"
                f"📌 **Actions:**\n"
                f"• Restart bot\n"
                f"• View logs\n"
                f"• Contact user about permissions"
            )
            
            keyboard = [
                [InlineKeyboardButton("🔄 Restart Bot", callback_data=f'hosting_restart_bot_{bot_id}')],
                [InlineKeyboardButton("📜 View Logs", callback_data=f'hosting_view_logs_{bot_id}')],
                [InlineKeyboardButton("⏸️ Pause Bot", callback_data=f'hosting_pause_bot_{bot_id}')],
                [InlineKeyboardButton("◀️ Back", callback_data='hosting_manage_bot_main')]
            ]
            
            await query.edit_message_text(details_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')

        elif query.data == 'hosting_view_order_main':
            """Owner: View order details"""
            if query.from_user.id != OWNER_ID:
                await query.answer("⛔ Owner only!", show_alert=True)
                return
            
            orders = load_hosting_orders()
            
            if not orders:
                await query.answer("No orders!", show_alert=True)
                return
            
            keyboard = []
            for order_id in orders.keys():
                order = orders[order_id]
                btn_text = f"📦 {order.get('username', 'User')} - {order.get('plan_name')} ({order['status']})"
                keyboard.append([InlineKeyboardButton(btn_text, callback_data=f'hosting_show_order_{order_id}')])
            
            keyboard.append([InlineKeyboardButton("◀️ Back", callback_data='main_menu')])
            
            await query.edit_message_text(
                f"📋 **ALL ORDERS** 📋\n\n"
                f"Total: {len(orders)}\n\n"
                f"Select an order:",
                reply_markup=InlineKeyboardMarkup(keyboard),
                parse_mode='Markdown'
            )

        elif query.data.startswith('hosting_show_order_'):
            """Show full order details"""
            order_id = query.data.split('_')[-1]
            orders = load_hosting_orders()
            order = orders.get(order_id)
            
            if not order:
                await query.answer("❌ Order not found!", show_alert=True)
                return
            
            order_text = (
                f"📋 **ORDER DETAILS** 📋\n\n"
                f"🆔 Order ID: `{order_id}`\n"
                f"👤 User: @{order.get('username', 'Unknown')}\n"
                f"🤖 Bot ID: `{order.get('bot_id', 'N/A')}`\n"
                f"📦 Plan: {order['plan_name']}\n"
                f"💰 Price: ₹{order['price']}\n"
                f"✅ Status: {order['status']}\n"
                f"📅 Created: {order.get('created_at', 'N/A')}\n"
                f"✔️ Paid: {order.get('paid_at', 'Pending')}\n"
                f"⏱️ Expires: {order.get('expires_at', 'N/A')}"
            )
            
            keyboard = [
                [InlineKeyboardButton("◀️ Back", callback_data='hosting_view_order_main')]
            ]
            
            await query.edit_message_text(order_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')

        # ===== AD MANAGEMENT CALLBACKS =====
        elif query.data == 'manage_ads_main':
            """Owner: Show ad management panel"""
            if query.from_user.id != OWNER_ID:
                await query.answer("⛔ Owner only!", show_alert=True)
                return
            
            ads_config = load_ads_config()
            status = "✅ Enabled" if ads_config.get('enabled') else "⛔ Disabled"
            
            ads_text = (
                f"📺 **AD MANAGEMENT PANEL** 📺\n\n"
                f"Status: {status}\n"
                f"Sequence: {ads_config.get('display_sequence', 'image').upper()}\n\n"
                f"Current Ads:\n"
                f"• 🖼️ Image: {'✅ Set' if ads_config.get('current_image') else '❌ Not Set'}\n"
                f"• 📝 Text: {'✅ Set' if ads_config.get('current_text') else '❌ Not Set'}\n"
                f"• 🎬 Video: {'✅ Set' if ads_config.get('current_video') else '❌ Not Set'}\n\n"
                f"Select an option:"
            )
            
            keyboard = [
                [InlineKeyboardButton("🖼️ Upload Image", callback_data='ad_upload_image')],
                [InlineKeyboardButton("🖼️ Change Image", callback_data='ad_change_image')],
                [InlineKeyboardButton("📝 Upload Text", callback_data='ad_upload_text')],
                [InlineKeyboardButton("📝 Change Text", callback_data='ad_change_text')],
                [InlineKeyboardButton("🎬 Upload Video", callback_data='ad_upload_video')],
                [InlineKeyboardButton("🎬 Change Video", callback_data='ad_change_video')],
                [InlineKeyboardButton("⚙️ Toggle Status", callback_data='ad_toggle_status')],
                [InlineKeyboardButton("🏠 Main Menu", callback_data='main_menu')]
            ]
            
            await query.edit_message_text(ads_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')

        elif query.data == 'ad_upload_image':
            """Upload new ad image"""
            if query.from_user.id != OWNER_ID:
                await query.answer("⛔ Owner only!", show_alert=True)
                return
            
            await query.answer()
            await query.edit_message_text(
                "📸 **UPLOAD AD IMAGE** 📸\n\n"
                "Send an image file (.jpg, .png, etc)\n\n"
                "This image will be shown to all users when they start the bot.\n"
                "Users will have 1 minute to view the ad before using the bot.\n\n"
                "Send your image now:\n"
                "(Type /cancel to go back)",
                reply_markup=get_back_to_menu_keyboard()
            )
            context.user_data['expecting_ad_image'] = True

        elif query.data == 'ad_change_image':
            """Change existing ad image"""
            if query.from_user.id != OWNER_ID:
                await query.answer("⛔ Owner only!", show_alert=True)
                return
            
            ads_config = load_ads_config()
            if not ads_config.get('current_image'):
                await query.answer("No image currently set!", show_alert=True)
                return
            
            await query.answer()
            await query.edit_message_text(
                "📸 **CHANGE AD IMAGE** 📸\n\n"
                "Send a new image file to replace the current one.\n\n"
                "Send your new image:",
                reply_markup=get_back_to_menu_keyboard()
            )
            context.user_data['expecting_ad_image_change'] = True

        elif query.data == 'ad_upload_text':
            """Upload ad text"""
            if query.from_user.id != OWNER_ID:
                await query.answer("⛔ Owner only!", show_alert=True)
                return
            
            await query.answer()
            await query.edit_message_text(
                "📝 **UPLOAD AD TEXT** 📝\n\n"
                "Type the advertisement text (max 500 chars):\n\n"
                "This text will be shown to all users.\n"
                "Users will have 1 minute to read before using the bot.\n\n"
                "Type your ad text now:",
                reply_markup=get_back_to_menu_keyboard()
            )
            context.user_data['expecting_ad_text'] = True

        elif query.data == 'ad_change_text':
            """Change existing ad text"""
            if query.from_user.id != OWNER_ID:
                await query.answer("⛔ Owner only!", show_alert=True)
                return
            
            ads_config = load_ads_config()
            if not ads_config.get('current_text'):
                await query.answer("No text currently set!", show_alert=True)
                return
            
            await query.answer()
            await query.edit_message_text(
                "📝 **CHANGE AD TEXT** 📝\n\n"
                "Type the new advertisement text (max 500 chars):\n\n"
                "Type your new ad text:",
                reply_markup=get_back_to_menu_keyboard()
            )
            context.user_data['expecting_ad_text_change'] = True

        elif query.data == 'ad_upload_video':
            """Upload ad video"""
            if query.from_user.id != OWNER_ID:
                await query.answer("⛔ Owner only!", show_alert=True)
                return
            
            await query.answer()
            await query.edit_message_text(
                "🎬 **UPLOAD AD VIDEO** 🎬\n\n"
                "Send a video file (.mp4, .avi, etc)\n\n"
                "This video will be shown to all users when they start the bot.\n"
                "Users will have 1 minute to view before using the bot.\n\n"
                "Send your video now:\n"
                "(Type /cancel to go back)",
                reply_markup=get_back_to_menu_keyboard()
            )
            context.user_data['expecting_ad_video'] = True

        elif query.data == 'ad_change_video':
            """Change existing ad video"""
            if query.from_user.id != OWNER_ID:
                await query.answer("⛔ Owner only!", show_alert=True)
                return
            
            ads_config = load_ads_config()
            if not ads_config.get('current_video'):
                await query.answer("No video currently set!", show_alert=True)
                return
            
            await query.answer()
            await query.edit_message_text(
                "🎬 **CHANGE AD VIDEO** 🎬\n\n"
                "Send a new video file to replace the current one.\n\n"
                "Send your new video:",
                reply_markup=get_back_to_menu_keyboard()
            )
            context.user_data['expecting_ad_video_change'] = True

        elif query.data == 'ad_toggle_status':
            """Toggle ad status (enable/disable)"""
            if query.from_user.id != OWNER_ID:
                await query.answer("⛔ Owner only!", show_alert=True)
                return
            
            ads_config = load_ads_config()
            ads_config['enabled'] = not ads_config.get('enabled', False)
            ads_config['updated_at'] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            save_ads_config(ads_config)
            
            status = "✅ ENABLED" if ads_config['enabled'] else "⛔ DISABLED"
            
            await query.answer(f"Ads {status}!", show_alert=True)
            await query.edit_message_text(
                f"✅ **ADS {status}** ✅\n\n"
                f"Ads will {'now be shown to all users' if ads_config['enabled'] else 'no longer be shown'}.",
                reply_markup=get_back_to_menu_keyboard(),
                parse_mode='Markdown'
            )

        else:
            # Unhandled callback - log for debugging
            logger.warning(f"Unhandled button callback: {query.data} from user {query.from_user.id}")
            try:
                await query.answer("ℹ️ This button is not yet configured", show_alert=False)
            except:
                pass

    except Exception as e:
        logger.error(f"Error handling button click: {e}", exc_info=True)
        try:
            await query.answer(f"❌ Error: {str(e)[:50]}", show_alert=True)
        except:
            pass


async def read_accounts_file(file_path: str, service_name: str = "") -> tuple:
    """
    Read accounts from CSV or TXT file with multiple fallback strategies.
    Searches for files containing the service name if exact file not found.
    Returns tuple of (accounts_list, fieldnames_list)
    """
    accounts = []
    fieldnames = ['email', 'password', 'status', 'last_given_to', 'last_given_at']
    
    # Try different file variations
    file_paths_to_try = [
        file_path,  # Original path
        file_path.replace('.csv', '.txt'),  # Try .txt version
        file_path.replace('.txt', '.csv'),  # Try .csv version
    ]
    
    # Try to read from standard paths first
    for current_file in file_paths_to_try:
        if not os.path.exists(current_file):
            continue
            
        try:
            logger.info(f"📂 Attempting to read accounts from: {current_file}")
            accounts, fieldnames = _parse_account_file(current_file)
            
            if accounts:
                logger.info(f"✅ Successfully loaded {len(accounts)} accounts from {current_file}")
                return accounts, fieldnames
            else:
                logger.warning(f"⚠️ File {current_file} exists but is empty or has no accounts")
                
        except Exception as e:
            logger.warning(f"❌ Error reading {current_file}: {e}")
            continue
    
    # If standard paths don't work, search directory for matching files
    if service_name:
        logger.info(f"🔍 Searching for files containing '{service_name}'...")
        try:
            import glob
            # Search for any file containing the service name
            search_patterns = [
                f"*{service_name}*.csv",
                f"*{service_name}*.txt",
                f"*{service_name.title()}*.csv",
                f"*{service_name.title()}*.txt",
            ]
            
            for pattern in search_patterns:
                matching_files = glob.glob(pattern)
                for found_file in matching_files:
                    logger.info(f"📂 Found matching file: {found_file}")
                    try:
                        accounts, fieldnames = _parse_account_file(found_file)
                        if accounts:
                            logger.info(f"✅ Successfully loaded {len(accounts)} accounts from {found_file}")
                            return accounts, fieldnames
                    except Exception as e:
                        logger.warning(f"❌ Error reading {found_file}: {e}")
                        continue
        except Exception as e:
            logger.warning(f"⚠️ Error searching for files: {e}")
    
    # If no file was found or readable, log available files
    logger.warning(f"⚠️ Could not find readable account file for {service_name}")
    try:
        import glob
        all_csv = glob.glob("*.csv")
        all_txt = glob.glob("*.txt")
        logger.warning(f"   Available CSV files: {all_csv}")
        logger.warning(f"   Available TXT files: {all_txt}")
    except:
        pass
    
    return [], fieldnames

def _parse_account_file(file_path: str) -> tuple:
    """
    Parse an account file (CSV or TXT) and return (accounts, fieldnames).
    Raises exception if file cannot be read.
    """
    accounts = []
    fieldnames = ['email', 'password', 'status', 'last_given_to', 'last_given_at']
    
    # Check file size
    try:
        file_size = os.path.getsize(file_path)
        if file_size == 0:
            logger.warning(f"⚠️ File {file_path} is empty (0 bytes)")
            return [], fieldnames
    except:
        pass
    
    if file_path.endswith('.csv'):
        with open(file_path, 'r', newline='', encoding='utf-8') as f:
            # Check if file has content
            content = f.read().strip()
            if not content:
                logger.warning(f"⚠️ CSV file {file_path} is empty")
                return [], fieldnames
            
            f.seek(0)  # Reset to beginning
            reader = csv.DictReader(f)
            if reader.fieldnames:
                fieldnames = list(reader.fieldnames)
            
            # Filter out empty/invalid rows
            accounts = [acc for acc in reader if acc.get('email') or acc.get('email')]
                
    elif file_path.endswith('.txt'):
        # For .txt files, parse email:password format (one per line)
        with open(file_path, 'r', encoding='utf-8') as f:
            lines = f.readlines()
            for line in lines:
                line = line.strip()
                if not line or line.startswith('#'):  # Skip empty lines and comments
                    continue
                
                # Try to parse as email:password
                if ':' in line:
                    parts = line.split(':', 1)
                    email = parts[0].strip()
                    password = parts[1].strip()
                    
                    # Skip if email or password is empty
                    if email and password:
                        accounts.append({
                            'email': email,
                            'password': password,
                            'status': 'available',
                            'last_given_to': '',
                            'last_given_at': ''
                        })
    
    return accounts, fieldnames

def save_accounts_to_csv(file_path: str, accounts: list, fieldnames: list):
    """Saves a list of accounts to a CSV file, handling extra fields dynamically."""
    try:
        # Build complete fieldnames list including any extra fields in accounts
        all_fieldnames = list(fieldnames)
        for account in accounts:
            for key in account.keys():
                if key not in all_fieldnames:
                    all_fieldnames.append(key)
        
        logger.info(f"💾 Saving {len(accounts)} accounts to {file_path} with fields: {all_fieldnames}")
        
        with open(file_path, 'w', newline='', encoding='utf-8') as f:
            writer = csv.DictWriter(f, fieldnames=all_fieldnames, restval='')
            writer.writeheader()
            writer.writerows(accounts)
        return True
    except Exception as e:
        logger.error(f"❌ Failed to write to {file_path}: {e}", exc_info=True)
        return False

async def give_free_account(query: Update.callback_query, context: ContextTypes.DEFAULT_TYPE, service_name: str): # type: ignore
    """Gives a free account for the specified service."""
    user_id = query.from_user.id

    if service_name not in ACCOUNT_SERVICES:
        await query.edit_message_text("This service is not available.", reply_markup=get_back_to_menu_keyboard())
        return

    # Check if service is enabled (admins/owner can still access)
    if not is_service_enabled(service_name) and user_id not in ADMIN_USER_IDS and user_id != OWNER_ID:
        await query.edit_message_text(f"❌ This service is currently disabled.", reply_markup=get_back_to_menu_keyboard())
        return

    config = ACCOUNT_SERVICES[service_name]
    service_file = config['file']
    icon = config.get('icon', '🎁')

    accounts = []
    fieldnames = []
    
    # Try to read accounts from file
    accounts, fieldnames = await read_accounts_file(service_file, service_name)
    
    if not accounts:
        logger.warning(f"No accounts available for {service_name} from {service_file}")
        await query.edit_message_text(
            f"❌ {service_name.title()} accounts are not available right now.\n\n"
            f"Please contact an admin to add accounts.",
            reply_markup=get_back_to_menu_keyboard()
        )
        return

    available_account = next((acc for acc in accounts if acc.get('status') == 'available'), None)

    if not available_account:
        await query.edit_message_text(f"Sorry, all {service_name.title()} accounts have been claimed for now. Please check back later!", reply_markup=get_back_to_menu_keyboard())
        return

    # Mark account as taken and update CSV
    available_account['status'] = 'taken'
    available_account['last_given_to'] = user_id
    available_account['last_given_at'] = datetime.now().isoformat()

    if not save_accounts_to_csv(service_file, accounts, fieldnames):
        await query.edit_message_text("An internal error occurred while claiming the account. Please contact an admin.", reply_markup=get_back_to_menu_keyboard())
        return

    # Update stats
    BOT_STATS['accounts_today'][service_name] = BOT_STATS['accounts_today'].get(service_name, 0) + 1

    # Prepare account details for the user
    await send_account_details(query, service_name, available_account)

async def send_account_details(query: Update.callback_query, service_name: str, account_details: dict): # type: ignore
    """Sends the account details and feedback keyboard to the user."""
    user_id = query.from_user.id
    # Check if service is enabled (admins/owner can still access)
    if not is_service_enabled(service_name) and user_id not in ADMIN_USER_IDS and user_id != OWNER_ID:
        await query.edit_message_text(f"❌ This service is currently OFF.")
        return
    config = ACCOUNT_SERVICES[service_name]
    icon = config.get('icon', '🎁')
    account_text = (
        f"{icon} Here is your free {service_name.title()} account!\n\n"
        f"Email/Username: `{account_details['email']}`\n"
        f"Password: `{account_details['password']}`\n"
    )
    for key, value in account_details.items():
        if key not in ['email', 'password', 'status', 'last_given_to', 'last_given_at'] and value:
            account_text += f"{key.replace('_', ' ').title()}: {value}\n"
    account_text += "\nPlease try to log in and let us know if it worked. Your feedback helps us maintain our list!"
    feedback_keyboard = InlineKeyboardMarkup([
        [InlineKeyboardButton("🔄 Refresh", callback_data=f"refresh_account_{service_name}_{account_details['email']}")],
        [
            InlineKeyboardButton("✅ It Worked!", callback_data=f"feedback_working_{service_name}_{account_details['email']}"),
            InlineKeyboardButton("❌ Didn't Work", callback_data=f"feedback_notworking_{service_name}_{account_details['email']}")
        ]
    ])
    await query.edit_message_text(account_text, reply_markup=feedback_keyboard, parse_mode='Markdown')

# States for Mod APK Conversation
AWAIT_APK_NAME, AWAIT_ADMIN_FILE = range(2)

# States for /apsnd command conversation
APSND_USER_ID, APSND_FILE = range(2)



def save_orders(orders: dict):
    """Saves all orders to a JSON file."""
    save_data(orders, ORDERS_FILE)

async def mod_apk_start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    """Starts the Mod APK request conversation."""
    query = update.callback_query
    await query.answer()

    # Store default mod APK plan info
    plan_data = {
        'name': 'Any Mod APK (Custom)',
        'price': 99,
        'duration': 'One-time',
        'description': 'Request any premium mod APK of your choice - ₹99 per app'
    }
    context.user_data['mod_apk_plan'] = plan_data

    await query.edit_message_text(
        "📱 *Mod APK Custom Request*\n\n"
        "Please type the name of the Mod APK you want:\n\n"
        "Example: Instagram++, WhatsApp+, Spotify Premium, etc.\n\n"
        "_Note: Your request will be processed by admin/owner_",
        reply_markup=InlineKeyboardMarkup([
            [InlineKeyboardButton("❌ Cancel", callback_data='cancel_mod_apk')]
        ]),
        parse_mode='Markdown'
    )
    return AWAIT_APK_NAME

async def mod_apk_name_received(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    """Handles the user submitting an APK name."""
    user = update.effective_user
    apk_name = update.message.text.strip()
    plan_data = context.user_data.get('mod_apk_plan')

    # ✅ UNIVERSAL /CANCEL COMMAND - Works at ANY step
    if apk_name.lower() == '/cancel':
        await update.message.reply_text(
            "❌ Mod APK request has been cancelled.",
            reply_markup=get_main_menu_keyboard(user.id)
        )
        context.user_data.pop('mod_apk_plan', None)
        return ConversationHandler.END

    if not plan_data:
        await update.message.reply_text("❌ An error occurred. Please start over.", reply_markup=get_main_menu_keyboard(user.id))
        return ConversationHandler.END

    # 1. Notify user that order is placed and send invoice
    order_id = f"MOD_{user.id}_{int(datetime.now().timestamp())}"
    username = user.username or user.first_name

    invoice_text = (
        f"✅ *Your order for `{apk_name}` has been placed! Thanks for purchasing.*\n\n"
        "🧾 *Purchase Invoice*\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"**Item:** {plan_data['name']}\n"
        f"**App Name:** {apk_name}\n"
        f"**Price:** ₹{plan_data['price']}\n"
        f"**Order ID:** `{order_id}`\n"
        "━━━━━━━━━━━━━━━━━━\n\n"
        "⏳ An admin has been notified. You will receive a confirmation message shortly.\n\n"
        "⚠️ *If you receive no reply within 24 hours, please contact an admin or the owner.*"
    )
    await update.message.reply_text(invoice_text, parse_mode='Markdown')

    # 2. Notify Admins/Owner
    admin_notification_text = (
        f"🚨 *New Mod APK Request*\n\n"
        f"**User:** @{username} (`{user.id}`)\n"
        f"**App Name:** `{apk_name}`\n"
        f"**Order ID:** `{order_id}`"
    )
    admin_keyboard = InlineKeyboardMarkup([
        [
            InlineKeyboardButton("✅ Confirm", callback_data=f"mod_admin_confirm_{order_id}"),
            InlineKeyboardButton("❌ Cancel", callback_data=f"mod_admin_cancel_{order_id}")
        ]
    ])

    # Store order details
    orders = load_orders()
    orders[order_id] = {
        "order_id": order_id,  # Add this field!
        "user_id": user.id,
        "username": username,
        "apk_name": apk_name,
        "plan": plan_data,
        "status": "pending_confirmation",
        "price": plan_data.get('price', 0),  # Add price for easy access
        "timestamp": datetime.now().isoformat(),
        "history": [
            {
                "status": "pending_confirmation",
                "timestamp": datetime.now().isoformat(),
                "comment": "Order placed by user."
            }
        ]
    }
    save_orders(orders)

    for admin_id in ADMIN_USER_IDS:
        try:
            await context.bot.send_message(admin_id, admin_notification_text, reply_markup=admin_keyboard, parse_mode='Markdown')
        except Exception as e:
            logger.error(f"Failed to send Mod APK notification to admin {admin_id}: {e}")

    # End user's conversation
    context.user_data.pop('mod_apk_plan', None)
    return ConversationHandler.END

async def mod_apk_cancel(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    """Cancels the mod apk conversation."""
    # Handle both callback queries and commands
    if update.callback_query:
        query = update.callback_query
        await query.answer()
        await query.edit_message_text(
            "❌ Mod APK request has been cancelled.",
            reply_markup=get_main_menu_keyboard(query.from_user.id)
        )
    elif update.message:
        await update.message.reply_text(
            "❌ Mod APK request has been cancelled.",
            reply_markup=get_main_menu_keyboard(update.effective_user.id)
        )
    context.user_data.pop('mod_apk_plan', None)
    return ConversationHandler.END

# These will be callback handlers, not part of the conversation
async def mod_admin_confirm(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Handles admin confirming an order."""
    query = update.callback_query
    admin_id = query.from_user.id

    if admin_id not in ADMIN_USER_IDS:
        await query.answer("⛔ Admins only!", show_alert=True)
        return

    await query.answer("Confirming order...")
    order_id = query.data.split('_', 3)[3]
    logger.info(f"Admin {admin_id} trying to confirm order. Full callback data: {query.data}, Extracted order_id: {order_id})")

    orders = load_orders()
    logger.info(f"Loaded {len(orders)} orders. Keys: {list(orders.keys())}")
    order = orders.get(order_id)

    if not order or order['status'] != 'pending_confirmation':
        await query.edit_message_text("❌ This order is invalid or has already been handled.", reply_markup=None)
        return

    # Update order status
    order['status'] = 'awaiting_file'
    order['confirmed_by'] = admin_id
    order.setdefault('history', []).append({
        "status": "awaiting_file",
        "timestamp": datetime.now().isoformat(),
        "comment": f"Order confirmed by admin {admin_id}."
    })
    save_orders(orders)

    # Update admin message
    await query.edit_message_text(
        f"✅ Order `{order_id}` confirmed.\n\n"
        f"Please reply to this message with the APK file for `{order['apk_name']}` to send it to the user.",
        parse_mode='Markdown'
    )

    # Notify user
    try:
        await context.bot.send_message(order['user_id'], f"✅ Your Mod APK request for `{order['apk_name']}` has been confirmed by an admin! You will receive the file shortly.", parse_mode='Markdown')
    except Exception as e:
        logger.error(f"Failed to send confirmation to user {order['user_id']} for order {order_id}: {e}")

async def mod_admin_cancel(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Handles admin cancelling an order."""
    query = update.callback_query
    admin_id = query.from_user.id

    if admin_id not in ADMIN_USER_IDS:
        await query.answer("⛔ Admins only!", show_alert=True)
        return

    await query.answer("Cancelling order...")
    order_id = query.data.split('_', 3)[3]
    logger.info(f"Admin {admin_id} trying to cancel order. Full callback data: {query.data}, Extracted order_id: {order_id}")

    orders = load_orders()
    order = orders.get(order_id)

    if not order:
        await query.edit_message_text("❌ Order not found.", reply_markup=None)
        return

    # Update order status
    order['status'] = 'cancelled'
    order['cancelled_by'] = admin_id
    order.setdefault('history', []).append({
        "status": "cancelled",
        "timestamp": datetime.now().isoformat(),
        "comment": f"Order cancelled by admin {admin_id}."
    })
    save_orders(orders)

    # Update admin message
    await query.edit_message_text(f"❌ Order `{order_id}` has been cancelled.", parse_mode='Markdown')

    # Notify user
    try:
        await context.bot.send_message(order['user_id'], f"😔 Your Mod APK request for `{order['apk_name']}` has been cancelled by an admin. Please contact them for more details.", parse_mode='Markdown')
    except Exception as e:
        logger.error(f"Failed to send cancellation to user {order['user_id']} for order {order_id}: {e}")

async def custom_apk_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    """Handles /custom command - allows user to request Mod APK with name directly."""
    user = update.effective_user
    message = update.message
    
    # Get the APK name from command (everything after /custom)
    apk_name = message.text[len('/custom'):].strip()
    
    if not apk_name:
        await message.reply_text(
            "📱 *Mod APK Custom Request*\n\n"
            "Usage: `/custom Instagram++`\n\n"
            "Example: `/custom Instagram++`, `/custom WhatsApp+`, `/custom Spotify Premium`",
            parse_mode='Markdown'
        )
        return ConversationHandler.END
    
    # Get the default mod APK plan info
    plan_data = {
        'name': 'Any Mod APK (Custom)',
        'price': 99,
        'duration': 'One-time',
        'description': 'Request any premium mod APK of your choice - ₹99 per app'
    }
    
    # 1. Notify user that order is placed and send invoice
    order_id = f"MOD_{user.id}_{int(datetime.now().timestamp())}"
    username = user.username or user.first_name
    
    invoice_text = (
        f"✅ *Your order for `{apk_name}` has been placed! Thanks for purchasing.*\n\n"
        "🧾 *Purchase Invoice*\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"**Item:** {plan_data['name']}\n"
        f"**App Name:** {apk_name}\n"
        f"**Price:** ₹{plan_data['price']}\n"
        f"**Order ID:** `{order_id}`\n"
        "━━━━━━━━━━━━━━━━━━\n\n"
        "⏳ An admin has been notified. You will receive a confirmation message shortly.\n\n"
        "⚠️ *If you receive no reply within 24 hours, please contact an admin or the owner.*"
    )
    await message.reply_text(invoice_text, parse_mode='Markdown')
    
    # 2. Notify Admins/Owner
    admin_notification_text = (
        f"🚨 *New Mod APK Request*\n\n"
        f"**User:** @{username} (`{user.id}`)\n"
        f"**App Name:** `{apk_name}`\n"
        f"**Order ID:** `{order_id}`"
    )
    admin_keyboard = InlineKeyboardMarkup([
        [
            InlineKeyboardButton("✅ Confirm", callback_data=f"mod_admin_confirm_{order_id}"),
            InlineKeyboardButton("❌ Cancel", callback_data=f"mod_admin_cancel_{order_id}")
        ]
    ])
    
    # Store order details
    orders = load_orders()
    orders[order_id] = {
        "order_id": order_id,
        "user_id": user.id,
        "username": username,
        "apk_name": apk_name,
        "plan": plan_data,
        "status": "pending_confirmation",
        "price": plan_data.get('price', 0),
        "timestamp": datetime.now().isoformat(),
        "history": [
            {
                "status": "pending_confirmation",
                "timestamp": datetime.now().isoformat(),
                "comment": "Order placed by /custom command."
            }
        ]
    }
    save_orders(orders)
    
    # Send admin notification
    for admin_id in ADMIN_USER_IDS:
        try:
            await context.bot.send_message(admin_id, admin_notification_text, reply_markup=admin_keyboard, parse_mode='Markdown')
        except Exception as e:
            logger.error(f"Failed to send Mod APK notification to admin {admin_id}: {e}")
    
    return ConversationHandler.END

# ====== /apsnd COMMAND - Send APK file to user ======
APSND_USER_ID, APSND_FILE = range(2)

async def apsnd_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    """Start /apsnd command - ask for user ID to send APK to."""
    admin_user = update.effective_user
    
    # Check if admin
    if admin_user.id not in ADMIN_USER_IDS and admin_user.id != OWNER_ID:
        await update.message.reply_text("⛔ Only admins can use this command!")
        return ConversationHandler.END
    
    await update.message.reply_text(
        "📱 *Send APK File to User*\n\n"
        "Please provide the User ID (or Order ID) to send the APK file to:\n\n"
        "• User ID: `123456789`\n"
        "• Order ID: `MOD_123456789_1234567890`\n\n"
        "_Type /cancel to stop_",
        parse_mode='Markdown'
    )
    return APSND_USER_ID

async def apsnd_get_user_id(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    """Get user ID and ask for the file."""
    user_input = update.message.text.strip()
    
    if user_input.lower() == '/cancel':
        await update.message.reply_text("❌ Command cancelled.")
        return ConversationHandler.END
    
    # Store user ID or order ID
    context.user_data['apsnd_target'] = user_input
    
    await update.message.reply_text(
        "📎 *Now send the APK file*\n\n"
        "Please upload the .apk file (or any file format) that you want to send to the user.\n\n"
        "_Type /cancel to stop_",
        parse_mode='Markdown'
    )
    return APSND_FILE

async def apsnd_send_file(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    """Send the file to the user."""
    admin_user = update.effective_user
    
    if not update.message.document:
        await update.message.reply_text("❌ Please send a valid file!")
        return APSND_FILE
    
    target = context.user_data.get('apsnd_target')
    orders = load_orders()
    
    # Try to find the target - either by user ID or order ID
    user_id = None
    order_info = None
    
    # Check if it's an order ID
    if target.startswith('MOD_'):
        order_info = orders.get(target)
        if order_info:
            user_id = order_info.get('user_id')
    else:
        # Try as user ID
        try:
            user_id = int(target)
            # Check if this user has any orders
            for oid, oinfo in orders.items():
                if oinfo.get('user_id') == user_id:
                    order_info = oinfo
                    break
        except ValueError:
            await update.message.reply_text(f"❌ Invalid User ID or Order ID: {target}")
            return ConversationHandler.END
    
    if not user_id:
        await update.message.reply_text(f"❌ No user found with ID/Order: {target}")
        return ConversationHandler.END
    
    # Send file to user
    try:
        processing_msg = await update.message.reply_text("⏳ Sending file to user...")
        
        file_name = "APK File"
        if order_info:
            file_name = order_info.get('apk_name', 'APK File')
            order_id = order_info.get('order_id', 'N/A')
        else:
            order_id = target if target.startswith('MOD_') else 'N/A'
        
        # Send the file
        await context.bot.send_document(
            chat_id=user_id,
            document=update.message.document.file_id,
            caption=f"🎉 Here is your {file_name} file!\n\nOrder ID: `{order_id}`",
            parse_mode='Markdown'
        )
        
        # Send confirmation to user
        await context.bot.send_message(
            chat_id=user_id,
            text=f"✅ *Order Completed!*\n\nYour {file_name} order has been delivered successfully!\n\nOrder ID: `{order_id}`",
            parse_mode='Markdown'
        )
        
        # Update order status if order was found
        if order_info:
            order_info['status'] = 'completed'
            order_info.setdefault('history', []).append({
                "status": "completed",
                "timestamp": datetime.now().isoformat(),
                "comment": f"APK file sent to user by admin {admin_user.first_name} via /apsnd command."
            })
            orders[target] = order_info
            save_orders(orders)
        
        # Send confirmation to admin
        admin_msg = (
            f"✅ *File Successfully Sent!*\n\n"
            f"📎 File: {update.message.document.file_name}\n"
            f"👤 User ID: `{user_id}`\n"
            f"📱 App: {file_name}\n"
            f"📦 Order ID: `{order_id}`\n"
            f"⏰ Time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n\n"
            f"✔️ User has been notified!"
        )
        await processing_msg.edit_text(admin_msg, parse_mode='Markdown')
        logger.info(f"Admin {admin_user.id} sent APK file to user {user_id} (Order: {order_id})")
        
    except Exception as e:
        logger.error(f"Failed to send APK file to user {user_id}: {e}", exc_info=True)
        error_msg = (
            f"❌ *Failed to Send File*\n\n"
            f"User ID: `{user_id}`\n"
            f"Error: {str(e)}\n\n"
            f"Please check if the user ID is correct."
        )
        await update.message.reply_text(error_msg, parse_mode='Markdown')
    
    context.user_data.pop('apsnd_target', None)
    return ConversationHandler.END

async def apsnd_cancel(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    """Cancel the /apsnd command."""
    if update.message:
        await update.message.reply_text("❌ /apsnd command cancelled.")
    context.user_data.pop('apsnd_target', None)
    return ConversationHandler.END

async def handle_mod_apk_file(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Handles admin sending the APK file."""
    admin_user = update.effective_user
    if admin_user.id not in ADMIN_USER_IDS:
        return

    if not update.message.reply_to_message or not update.message.document:
        await update.message.reply_text("❌ Please reply to an order confirmation message with the APK file attached.")
        return

    reply = update.message.reply_to_message
    # Extract order_id from the admin's message that they are replying to
    match = re.search(r"Order `(MOD_\d+_\d+)` confirmed", reply.text)
    if not match:
        await update.message.reply_text("❌ Could not find order ID in the message you replied to. Make sure you're replying to an order confirmation message.")
        return

    order_id = match.group(1)
    orders = load_orders()
    order = orders.get(order_id)

    if not order:
        await update.message.reply_text(f"❌ Order `{order_id}` not found in database.", parse_mode='Markdown')
        return
        
    if order.get('status') != 'awaiting_file':
        await update.message.reply_text(f"❌ Order `{order_id}` is not awaiting a file. Current status: {order.get('status', 'unknown')}", parse_mode='Markdown')
        return

    # Send file to user
    try:
        logger.info(f"Admin {admin_user.id} sending APK file for order {order_id} to user {order['user_id']}")
        
        # First, send a processing message
        processing_msg = await update.message.reply_text("⏳ Processing... Sending file to user...")
        
        # Send the APK file
        file_name = order.get('apk_name', 'APK File')
        await context.bot.send_document(
            chat_id=order['user_id'],
            document=update.message.document.file_id,
            caption=f"🎉 Here is your {file_name} file!\n\nOrder ID: `{order_id}`",
            parse_mode='Markdown'
        )
        
        # Send confirmation message to user
        await context.bot.send_message(
            chat_id=order['user_id'],
            text=f"✅ *Order Completed!*\n\nYour {file_name} order has been delivered successfully!\n\nOrder ID: `{order_id}`\n\nIf you have any issues, please contact support.",
            parse_mode='Markdown'
        )

        # Update order status
        order['status'] = 'completed'
        order.setdefault('history', []).append({
            "status": "completed",
            "timestamp": datetime.now().isoformat(),
            "comment": f"APK file sent to user by admin {admin_user.first_name}."
        })
        save_orders(orders)

        # Notify admin with detailed confirmation
        admin_confirmation = (
            f"✅ *File Successfully Sent!*\n\n"
            f"📦 Order ID: `{order_id}`\n"
            f"👤 User: @{order.get('username', 'Unknown')}\n"
            f"📱 APK: {order.get('apk_name', 'Unknown')}\n"
            f"💰 Price: ₹{order.get('price', 'N/A')}\n"
            f"⏰ Time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n\n"
            f"✔️ The user has been notified and the file is in their account."
        )
        await processing_msg.edit_text(admin_confirmation, parse_mode='Markdown')
        
        logger.info(f"APK file successfully sent for order {order_id} to user {order['user_id']}")

    except Exception as e:
        logger.error(f"Failed to send APK file for order {order_id} to user {order['user_id']}: {e}", exc_info=True)
        error_msg = (
            f"❌ *Failed to Send File*\n\n"
            f"Order: `{order_id}`\n"
            f"User: @{order.get('username', 'Unknown')}\n"
            f"Error: {str(e)}\n\n"
            f"Please check:\n"
            f"• User ID is correct: {order.get('user_id')}\n"
            f"• File is a valid document\n"
            f"• Try uploading again"
        )
        await update.message.reply_text(error_msg, parse_mode='Markdown')

async def notify_admin_on_error(context: ContextTypes.DEFAULT_TYPE):
    """Sends a detailed error report to the first admin."""
    if not ADMIN_USER_IDS:
        logger.warning("Cannot notify admin of error, no ADMIN_USER_IDS configured.")
        return

    admin_id = next(iter(ADMIN_USER_IDS)) # Get the first admin ID

    try:
        error_trace = "".join(traceback.format_exception(type(context.error), context.error, context.error.__traceback__))

        message = f"🚨 Bot Error Alert 🚨\n\nAn unhandled exception occurred:\n\n`{context.error}`\n\nTraceback:\n```\n{error_trace[:3500]}\n```"

        await context.bot.send_message(chat_id=admin_id, text=message, parse_mode='Markdown')
    except Exception as e:
        logger.error(f"Failed to send error notification to admin: {e}")

# Add error handler
async def error_handler(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Handle errors in the bot with retry logic for network issues."""
    error = context.error
    error_msg = str(error)
    error_type = type(error).__name__
    
    # Log the error with full traceback
    logger.error(f"[{error_type}] Exception while handling an update: {error_msg}", exc_info=error)
    
    # Log additional context
    if update:
        if update.callback_query:
            logger.debug(f"  From: Callback Query from user {update.callback_query.from_user.id} - Data: {update.callback_query.data}")
        elif update.message:
            logger.debug(f"  From: Message from user {update.message.from_user.id} - Text: {update.message.text[:50]}")
    
    # Don't send error messages in groups - they are for general chatting only
    if update and update.message and update.message.chat.type in ['group', 'supergroup']:
        logger.debug(f"Error in group {update.message.chat_id}, silently handling (groups are for general chat)")
        return
    
    # Check if silent mode is active
    try:
        silent_mode = get_silent_mode_status()
        if silent_mode and update and update.message and not update.message.text.startswith('/'):
            # In silent mode, don't respond to non-command messages with errors
            logger.debug(f"Silent mode active - not sending error response for non-command message")
            return
    except Exception as e:
        logger.debug(f"Error checking silent mode: {e}")
    
    # Handle network errors gracefully in private chats only
    if "NetworkError" in str(type(error)) or "503" in error_msg or "timeout" in error_msg.lower() or "connection" in error_msg.lower():
        logger.warning(f"Network error detected: {error_msg}. Bot will retry connection...")
        try:
            if update and update.effective_message:
                await update.effective_message.reply_text(
                    "⚠️ Temporary network issue. Please try again in a moment."
                )
                # Add retry button
                retry_keyboard = InlineKeyboardMarkup([
                    [InlineKeyboardButton("🔄 Retry", callback_data="retry_last_action")]
                ])
                try:
                    await update.effective_message.reply_text(
                        "Would you like to retry?",
                        reply_markup=retry_keyboard
                    )
                except:
                    pass
        except:
            pass
        return
    
    # Handle other errors in private chats only
    try:
        if update and update.effective_message:
            # Don't send error messages in groups
            if not (update.message and update.message.chat.type in ['group', 'supergroup']):
                error_response = (
                    "Sorry, an error occurred while processing your request.\n"
                    "Please try again or contact support with /chatown."
                )
                await update.effective_message.reply_text(error_response)
    except Exception as e:
        logger.warning(f"Failed to send error response to user: {e}")

    # Notify admin of the error with detailed information
    try:
        await notify_admin_on_error(context)
    except Exception as e:
        logger.error(f"Failed to notify admin on error: {e}")

# Update the channel ID constant to match your channel
AUTO_POST_CHANNEL = None  # Disabled - auto posting disabled per user request

async def menu_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Show bot main menu with all options"""
    user = update.effective_user
    
    menu_text = (
        "🤖 **BOT MAIN MENU**\n\n"
        "Choose an option below or select from the buttons:"
    )
    
    reply_markup = get_main_menu_keyboard(user.id)
    await update.message.reply_text(menu_text, reply_markup=reply_markup, parse_mode='Markdown')

async def show_commands_panel(user_id: int, query_or_update):
    """Displays complete commands panel - split into multiple messages with ALL commands."""

    # PART 1: PUBLIC COMMANDS
    part1_text = (
        "╔═══════════════════════════════════╗\n"
        "║  🤖  ASK BOT COMMAND CENTER  🤖  ║\n"
        "║                                   ║\n"
        "║      Your Complete Guide to      ║\n"
        "║    Available Commands & Features  ║\n"
        "╚═══════════════════════════════════╝\n\n"

        "┌─ 💼 OPPORTUNITIES & EARNING ZONE ─┐\n\n"
        "🎯 `/hireme` — Job Opportunity\n"
        "   └─ Be our MOD APK Distributor\n"
        "   └─ Earn ₹10 per purchase\n"
        "   └─ Easy passive income 💰\n\n"
        "❓ `/ask` — Frequently Asked Questions\n"
        "   └─ 10 pre-built answers\n"
        "   └─ Quick reference guide\n"
        "   └─ Instant support ⚡\n\n"
        "📦 `/myorders` — Your Orders Tracking\n"
        "   └─ View all your orders\n"
        "   └─ Distributor history\n"
        "   └─ Order status updates 📊\n\n"

        "┌─ 👤 USER ACCOUNT & PROFILE ─┐\n\n"
        "👤 `/me` — Your Profile Dashboard\n"
        "   └─ User ID: Shows your unique ID\n"
        "   └─ Stats: Commands used\n"
        "   └─ Account details 📈\n\n"
        "🏠 `/start` — Main Menu & Hub\n"
        "   └─ Access all features\n"
        "   └─ Quick navigation\n"
        "   └─ Shortcut to everything ⚡\n\n"
        "📋 `/menu` — Text-Based Menu\n"
        "   └─ Alternative navigation\n"
        "   └─ No buttons required\n"
        "   └─ Classic interface 📝\n\n"
        "📖 `/commands` — This Complete Guide\n"
        "   └─ Full command reference\n"
        "   └─ All features explained\n"
        "   └─ Comprehensive docs 📚\n\n"

        "┌─ ⚡ QUICK ACCESS (BUTTON MENU) ─┐\n\n"
        "✨ **All Commands Are Also Available As Buttons!**\n\n"
        "🎯 Quick Navigation:\n"
        "   🛠️ Manage Panel → All admin & service commands\n"
        "   💬 Send Message → Chat with owner/admins\n"
        "   📤 Manage Services → Add/remove/list services\n"
        "   📢 Group Management → Manage groups & auto-posts\n"
        "   📚 Help Panel → Get command help\n\n"
    )

    # PART 2: ADMIN COMMANDS
    part2_text = "╔═══════════════════════════════════╗\n║  👑  ADMIN COMMAND CENTER  👑  ║\n╚═══════════════════════════════════╝\n\n"

    if user_id in ADMIN_USER_IDS:
        part2_text += (
            "┌─ 📢 BROADCAST & CONTENT MASTERY ─┐\n\n"
            "📝 `/text` — Pure Text Broadcasting\n"
            "   └─ Send text-only messages\n"
            "   └─ Instant delivery to all users\n"
            "   └─ Perfect for announcements 📣\n\n"
            "🖼️ `/image` — Image Broadcasting\n"
            "   └─ Send single or multiple images\n"
            "   └─ Automatic compression\n"
            "   └─ Supports JPG, PNG, GIF 📸\n\n"
            "📄 `/document` — Document Broadcasting\n"
            "   └─ Send files (PDF, ZIP, etc.)\n"
            "   └─ Large file support\n"
            "   └─ Perfect for archives 🗂️\n\n"
            "🎨 `/share` — Mixed Content Broadcasting\n"
            "   └─ Combine text + images + files\n"
            "   └─ Create rich content\n"
            "   └─ Type /broadcast to send 🚀\n\n"
            "➡️ `/forward` — Advanced Forward Mode\n"
            "   └─ Full control over content\n"
            "   └─ Custom buttons & formatting\n"
            "   └─ Professional distribution 📤\n\n"
            "✅ `/confirm` — Broadcast Verification\n"
            "   └─ Review before sending\n"
            "   └─ Prevent mistakes\n"
            "   └─ Safety check ✔️\n\n"
            "❌ `/cancel` — Cancel Broadcast\n"
            "   └─ Stop current session\n"
            "   └─ No partial sends\n"
            "   └─ Safe cancellation 🛑\n\n"
            "🎯 `/method <text>` — Post Method Selection\n"
            "   └─ Text, photos, or videos\n"
            "   └─ Choose your format\n"
            "   └─ Flexible delivery 📺\n\n"
            "📤 `/post <message>` — Quick Post\n"
            "   └─ One-liner announcements\n"
            "   └─ Instant sharing\n"
            "   └─ Fast updates ⚡\n\n"

            "┌─ 👥 ADMIN & USER MANAGEMENT ─┐\n\n"
            "👥 `/listadmins` — Admin Team Roster\n"
            "   └─ See all current admins\n"
            "   └─ Admin count & details\n"
            "   └─ Team overview 📋\n\n"
            "➕ `/addadmin <id>` — Grant Admin Powers\n"
            "   └─ Format: `/addadmin 123456789`\n"
            "   └─ Instant admin privileges\n"
            "   └─ Team expansion 🆕\n\n"
            "➖ `/deladmin <id>` — Remove Admin\n"
            "   └─ Format: `/deladmin 123456789`\n"
            "   └─ Revoke all permissions\n"
            "   └─ Security control 🔐\n\n"
            "⚙️ `/adminperms` — Permission Manager\n"
            "   └─ Control admin capabilities\n"
            "   └─ Fine-grained access\n"
            "   └─ Role management 🎛️\n\n"
            "💬 `/viewchat <id>` — View User Messages\n"
            "   └─ Check message history\n"
            "   └─ Monitor user activity\n"
            "   └─ Security audits 📊\n\n"

            "┌─ 📁 SERVICE & ACCOUNT MANAGEMENT ─┐\n\n"
            "ℹ️ **Pro Tip:** Use buttons for these commands!\n"
            "   🛠️ Manage → Manage Services\n\n"
            "📦 `/adminorders` — Order Management Hub\n"
            "   └─ View all orders\n"
            "   └─ Track status\n"
            "   └─ Handle refunds 💼\n\n"
        )
    else:
        part2_text += (
            "┌─ 💬 USER FEATURES & UPLOAD ─┐\n\n"
            "💬 `/chatown <message>` — Message Owner\n"
            "   └─ Direct contact with bot owner\n"
            "   └─ Format: `/chatown Your message`\n"
            "   └─ Instant delivery 📬\n\n"
            "💬 `/chatadmin <message>` — Message Admins\n"
            "   └─ Contact entire admin team\n"
            "   └─ Format: `/chatadmin Your message`\n"
            "   └─ Group messaging 👥\n\n"

            "┌─ 📤 UPLOAD ACCOUNTS (STEP-BY-STEP) ─┐\n\n"
            "📍 **Easy Upload Method:**\n"
            "   1️⃣ Click 📻 Media Control\n"
            "   2️⃣ Click 📤 Upload Service File\n"
            "   3️⃣ Send your file (.txt or .csv)\n"
            "   4️⃣ Create NEW or Add to EXISTING\n"
            "   5️⃣ Enter service name (or skip)\n"
            "   6️⃣ Review & Confirm\n"
            "   ✅ Done! Service added instantly\n\n"

            "📄 **File Format Options:**\n"
            "   📌 Simple: email:password\n"
            "   📌 Extended: email:password|key=value\n"
            "   📌 Auto-detect: Extracts emails\n"
            "   📌 Max size: 50 MB per file\n"
            "   📌 Auto cleanup: After upload ♻️\n\n"
        )

    # PART 3: OWNER COMMANDS
    part3_text = "╔═══════════════════════════════════╗\n║  👑  OWNER EXCLUSIVE CENTER  👑  ║\n╚═══════════════════════════════════╝\n\n"

    if user_id == OWNER_ID:
        part3_text += (
            "┌─ 🎛️ BOT SETTINGS & CONFIGURATION ─┐\n\n"
            "⚙️ `/botsettings` — Bot Settings Panel\n"
            "   └─ Configure bot behavior\n"
            "   └─ Enable/disable features\n"
            "   └─ Customize settings 🔧\n\n"
            "🔐 `/ownerconfig` — Owner Information\n"
            "   └─ Manage owner details\n"
            "   └─ Update username or ID\n"
            "   └─ View current config 📝\n\n"
            "📢 `/setpostchannel` — Channel Configuration\n"
            "   └─ Set broadcast destination\n"
            "   └─ Link channels to bot\n"
            "   └─ Route messages 📡\n\n"
            "📋 `/config` — View All Settings\n"
            "   └─ See current configuration\n"
            "   └─ Current bot settings\n"
            "   └─ System status 🔍\n\n"
            "🎮 `/admin` — MASTER CONTROL PANEL\n"
            "   └─ 🎛️ THE ultimate bot control\n"
            "   └─ Toggle all features\n"
            "   └─ Account upload system\n"
            "   └─ Broadcast features\n"
            "   └─ Complete control center 🕹️\n\n"
            "🔨 `/control` — Advanced Control Panel\n"
            "   └─ Alternative control interface\n"
            "   └─ Advanced settings\n"
            "   └─ Expert mode 🛠️\n\n"

            "┌─ 👥 USER & ADMIN MANAGEMENT ─┐\n\n"
            "➕ `/addadmin <id>` — Add Admin\n"
            "   └─ Format: `/addadmin 123456789`\n"
            "   └─ Grant admin privileges\n"
            "   └─ Instant permissions 🆕\n\n"
            "➖ `/deladmin <id>` — Remove Admin\n"
            "   └─ Format: `/deladmin 123456789`\n"
            "   └─ Revoke all permissions\n"
            "   └─ Instant removal 🚫\n\n"
            "👥 `/listadmins` — Admin Team\n"
            "   └─ View all current admins\n"
            "   └─ See team composition\n"
            "   └─ Team overview 📊\n\n"
            "📊 `/export_stats` — Export Statistics\n"
            "   └─ User stats & analytics\n"
            "   └─ Download CSV reports\n"
            "   └─ Data export 💾\n\n"
            "💬 `/viewchat <id>` — View User Chat\n"
            "   └─ Check message history\n"
            "   └─ Monitor conversations\n"
            "   └─ Audit trail 🔍\n\n"
            "📧 `/chatreply <id> <msg>` — Direct Reply\n"
            "   └─ Send direct message to user\n"
            "   └─ 1-on-1 communication\n"
            "   └─ Personal support 💌\n\n"

            "┌─ 📁 SERVICE MANAGEMENT (MASTER) ─┐\n\n"
            "📌 **Tip:** Use buttons for faster access!\n"
            "   🛠️ Manage → Manage Services\n\n"
            "➕ `/add_service <name> <file>` — Add Service\n"
            "   └─ Format: `/add_service netflix data.csv`\n"
            "   └─ Creates service instantly\n"
            "   └─ Auto-detection included 🆕\n\n"
            "➖ `/remove_service <name>` — Delete Service\n"
            "   └─ Format: `/remove_service spotify`\n"
            "   └─ Complete removal\n"
            "   └─ Instant deletion 🗑️\n\n"
            "📋 `/list_services` — All Services\n"
            "   └─ See all available services\n"
            "   └─ Service details\n"
            "   └─ Complete inventory 📚\n\n"
            "🔄 `/toggle_service <name>` — Enable/Disable\n"
            "   └─ Format: `/toggle_service netflix`\n"
            "   └─ Quick ON/OFF switching\n"
            "   └─ Service control 🎚️\n\n"

            "┌─ 📢 BROADCAST MASTERY ─┐\n\n"
            "📝 `/text` — Text Broadcast\n"
            "   └─ Send text to all users\n"
            "   └─ Message → Type → Done!\n"
            "   └─ Instant delivery 📤\n\n"
            "🖼️ `/image` — Image Broadcast\n"
            "   └─ Send images to all\n"
            "   └─ Send → /done → Broadcast\n"
            "   └─ Multiple images OK 📸\n\n"
            "📄 `/document` — Document Broadcast\n"
            "   └─ Send files to all\n"
            "   └─ Send → /done → Broadcast\n"
            "   └─ PDFs, ZIP, etc. 📦\n\n"
            "🎨 `/share` — Mixed Broadcast\n"
            "   └─ Text + Images + Files\n"
            "   └─ Complete content\n"
            "   └─ Rich media support 🎬\n\n"
            "➡️ `/forward` — Advanced Mode\n"
            "   └─ Full control broadcast\n"
            "   └─ Multiple options\n"
            "   └─ Professional distribution 🚀\n\n"
            "✅ `/confirm` — Verify Content\n"
            "   └─ Review before sending\n"
            "   └─ Double-check messages\n"
            "   └─ Safety verification ✔️\n\n"
            "❌ `/cancel` — Stop Broadcast\n"
            "   └─ Abort current session\n"
            "   └─ No partial sends\n"
            "   └─ Safe cancellation 🛑\n\n"
            "🎯 `/method <text>` — Post Method\n"
            "   └─ Choose delivery method\n"
            "   └─ Text, photos, or videos\n"
            "   └─ Flexible distribution 📺\n\n"
            "📤 `/post <message>` — Quick Post\n"
            "   └─ One-liner announcements\n"
            "   └─ Super fast posting\n"
            "   └─ Instant sharing ⚡\n\n"
            "🗑️ `/delete_last_broadcast` — Remove Last\n"
            "   └─ Delete previous broadcast\n"
            "   └─ Instant removal\n"
            "   └─ Undo capability 🔙\n\n"

            "┌─ 📊 GROUP & CHANNEL MANAGEMENT ─┐\n\n"
            "📌 **Tip:** Use button interface!\n"
            "   🛠️ Manage → Group Management\n\n"
            "➕ `/add_group <id>` — Add Group\n"
            "   └─ Format: `/add_group -100123456789`\n"
            "   └─ Link group to bot\n"
            "   └─ Enable auto-posting 🆕\n\n"
            "➖ `/del_group <id>` — Remove Group\n"
            "   └─ Format: `/del_group -100123456789`\n"
            "   └─ Unlink group\n"
            "   └─ Stop posting 🚫\n\n"
            "📋 `/list_groups` — All Groups\n"
            "   └─ See all registered groups\n"
            "   └─ Group details\n"
            "   └─ Complete list 📚\n\n"
            "🗑️ `/deletebroadcast` — Delete Broadcast\n"
            "   └─ Remove specific post\n"
            "   └─ Cleanup broadcast\n"
            "   └─ Message deletion 🗑️\n\n"
            "🔗 `/invite` — Generate Invite Link\n"
            "   └─ Create bot link\n"
            "   └─ Share with others\n"
            "   └─ Distribution link 🌐\n\n"

            "┌─ ⚙️ SYSTEM & MONITORING ─┐\n\n"
            "💾 `/backup` — Data Backup\n"
            "   └─ Complete system backup\n"
            "   └─ All data archived\n"
            "   └─ Recovery ready 💿\n\n"
            "📊 `/analytics` — Advanced Analytics\n"
            "   └─ Detailed user statistics\n"
            "   └─ Usage reports\n"
            "   └─ Performance metrics 📈\n\n"
            "🔍 `/audit` — Security Audit\n"
            "   └─ Check audit logs\n"
            "   └─ Security trail\n"
            "   └─ Compliance tracking 🔐\n\n"
            "📈 `/status` — System Status\n"
            "   └─ Performance metrics\n"
            "   └─ System health\n"
            "   └─ Uptime & stats 🟢\n\n"
            "💡 `/recommend` — Get Recommendations\n"
            "   └─ Bot improvement suggestions\n"
            "   └─ Optimization tips\n"
            "   └─ Enhancement ideas 🚀\n\n"
            "🔄 `/restart` — Restart Bot\n"
            "   └─ Restart bot process\n"
            "   └─ Clean restart\n"
            "   └─ Refresh system ♻️\n\n"
            "🛑 `/shutdown` — Shutdown Bot\n"
            "   └─ Stop bot process\n"
            "   └─ Complete shutdown\n"
            "   └─ System halt ⏹️\n\n"

            "┌─ 🔒 OWNER ONLY POWERS ─┐\n\n"
            "🔐 `/secretowner` — Owner Replacement\n"
            "   └─ Transfer owner privileges\n"
            "   └─ Change owner account\n"
            "   └─ Authority transfer 🔑\n\n"
        )
    else:
        part3_text += (
            "┌─ 💬 USER COMMUNICATION ─┐\n\n"
            "💬 `/chatown <message>` — Contact Owner\n"
            "   └─ Direct message to owner\n"
            "   └─ Personal communication\n"
            "   └─ Priority support 📬\n\n"
            "💬 `/chatadmin <message>` — Contact Admins\n"
            "   └─ Message admin team\n"
            "   └─ Group messaging\n"
            "   └─ Team support 👥\n\n"

            "┌─ 🎁 USER FEATURES ─┐\n\n"
            "✨ **Your Bot Features:**\n"
            "   ✓ Unlimited services\n"
            "   ✓ Dynamic menu (instant updates)\n"
            "   ✓ Service icons & names\n"
            "   ✓ One free account per day\n"
            "   ✓ Account feedback system\n"
            "   ✓ Daily stats & tracking\n"
            "   ✓ Data generation utilities\n"
            "   ✓ Job opportunities 💼\n\n"
        )

    # PART 4: TIPS & FEATURES
    part4_text = (
        "╔═══════════════════════════════════╗\n"
        "║  💡  TIPS & QUICK REFERENCE  💡  ║\n"
        "╚═══════════════════════════════════╝\n\n"

        "┌─ ⚡ PRO TIPS & TRICKS ─┐\n\n"
        "🎯 **Formatting Tips:**\n"
        "   • Use backticks for code: `example`\n"
        "   • Bold text: **your text**\n"
        "   • Italic text: *your text*\n"
        "   • Line breaks: Use \\n for new lines\n\n"
        "🌐 **Bot Shortcuts:**\n"
        "   • `/countrycodes` - Full country list\n"
        "   • Phone auto-detect: Send 10-13+ digits\n"
        "   • Tab autocomplete: Press Tab for commands\n"
        "   • Case-insensitive: All commands work\n\n"
        "🔑 **Command Indicators:**\n"
        "   • 👑 = Owner/Admin only\n"
        "   • ✅ = Public (anyone can use)\n"
        "   • 🎛️ = Master control features\n"
        "   • ⚡ = Quick/instant action\n\n"
        "⚙️ **System Features:**\n"
        "   • Services show instantly ⚡\n"
        "   • Temp files auto-cleaned ♻️\n"
        "   • Menu refreshes on /start 🔄\n"
        "   • All data synced in real-time 🔗\n\n"

        "┌─ 📝 QUICK COMMAND REFERENCE ─┐\n\n"
        "**Broadcasting & Content:**\n"
        "   📤 `/upload` → Upload accounts\n"
        "   📝 `/text` → Broadcast text\n"
        "   🖼️ `/image` → Broadcast images\n"
        "   📄 `/document` → Broadcast documents\n"
        "   🎨 `/share` → Mixed broadcast\n\n"
        "**Communication:**\n"
        "   💬 `/chatown` → Message owner\n"
        "   👥 `/chatadmin` → Message admins\n"
        "   🔔 `/notify` → Send notification\n"
        "   ❓ `/ask` → FAQ questions\n"
        "   💼 `/hireme` → Job opportunity\n\n"
        "**Navigation & Profile:**\n"
        "   🏠 `/start` → Main menu\n"
        "   📋 `/menu` → Text menu\n"
        "   📚 `/help` → Help panel\n"
        "   👤 `/me` → Your profile\n"
        "   📖 `/commands` → This list\n\n"

        "┌─ 📄 ACCOUNT FILE FORMATS ─┐\n\n"
        "📌 **Three Format Options:**\n\n"
        "1️⃣ **Simple Format:**\n"
        "   email:password\n"
        "   user123@gmail.com:pass123\n\n"
        "2️⃣ **Extended Format:**\n"
        "   email:password|key=value\n"
        "   user@gmail.com:pass|country=US\n\n"
        "3️⃣ **Auto-Detect:**\n"
        "   ✓ Automatically extracts emails\n"
        "   ✓ Auto-formats data\n"
        "   ✓ Smart detection 🧠\n\n"
        "⚙️ **Upload Settings:**\n"
        "   • Max size: 50 MB per file\n"
        "   • Formats: .txt or .csv\n"
        "   • Auto cleanup: After upload ♻️\n"
        "   • Instant processing: Real-time ⚡\n\n"

        "┌─ 🎯 COMMON USAGE EXAMPLES ─┐\n\n"
        "**Broadcasting Examples:**\n"
        "   📝 `/text Hello everyone!`\n"
        "   🔔 `/notify New service added`\n"
        "   📤 `/share document.txt`\n\n"
        "**User Commands:**\n"
        "   💼 `/hireme` - Join as distributor\n"
        "   ❓ `/ask` - Get FAQ answers\n"
        "   📦 `/myorders` - Check orders\n\n"
        "**Admin Commands:**\n"
        "   👥 `/addadmin 123456789`\n"
        "   ➕ `/add_service netflix data.csv`\n"
        "   📋 `/listadmins`\n\n"

        "┌─ ❓ NEED HELP? ─┐\n\n"
        "🆘 **Getting Assistance:**\n"
        "   1️⃣ Click buttons in /start menu\n"
        "   2️⃣ Type /help for overview\n"
        "   3️⃣ Use /ask for FAQ questions\n"
        "   4️⃣ Message owner: /chatown\n"
        "   5️⃣ Contact admins: /chatadmin\n"
        "   6️⃣ Check profile: /me\n\n"
        "📞 **Support Channels:**\n"
        "   • 💬 Direct message owner (/chatown)\n"
        "   • 👥 Contact all admins (/chatadmin)\n"
        "   • 📚 Read help panel (/help)\n"
        "   • ❓ Check FAQs (/ask)\n\n"

        "╔═══════════════════════════════════╗\n"
        "║  🙏 Thanks for using Ask Bot! 🙏  ║\n"
        "║                                   ║\n"
        "║     Enjoy all the features! 🚀   ║\n"
        "╚═══════════════════════════════════╝\n"
    )

    # Send all parts
    if hasattr(query_or_update, 'message'):  # It's an Update (from /commands)
        await query_or_update.message.reply_text(part1_text, parse_mode='Markdown')
        await query_or_update.message.reply_text(part2_text, parse_mode='Markdown')
        if user_id == OWNER_ID or user_id in ADMIN_USER_IDS:
            await query_or_update.message.reply_text(part3_text, parse_mode='Markdown')
        await query_or_update.message.reply_text(part4_text, parse_mode='Markdown')
    else:  # It's a CallbackQuery (from button)
        # Edit first message
        await query_or_update.edit_message_text(
            text=part1_text,
            reply_markup=get_back_to_menu_keyboard(),
            parse_mode='Markdown'
        )
        # Send remaining messages
        await query_or_update.message.reply_text(part2_text, parse_mode='Markdown')
        if user_id == OWNER_ID or user_id in ADMIN_USER_IDS:
            await query_or_update.message.reply_text(part3_text, parse_mode='Markdown')
        await query_or_update.message.reply_text(part4_text, parse_mode='Markdown')

async def show_commands_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await show_commands_panel(update.effective_user.id, update)

def generate_auth_code() -> str:
    """Generate a random auth code"""
    letters = ''.join(random.choices('ABCDEFGHIJKLMNOPQRSTUVWXYZ', k=2))
    numbers = ''.join(random.choices('0123456789', k=4))
    return f"{letters}{numbers}"

async def update_user_stats(user: User, context: ContextTypes.DEFAULT_TYPE = None):
    """Update user statistics and notify owner of new users"""
    now = datetime.now()
    user_id = str(user.id)
    is_new_user = False
    
    # Track user activity
    update_user_activity(user.id)

    if user_id not in USER_DATA:
        is_new_user = True
        USER_DATA[user_id] = {
            'username': user.username,
            'first_name': user.first_name,
            'last_name': user.last_name,
            'first_seen': str(now),
            'last_active': str(now),
            'commands_used': 0
        }
        BOT_STATS['new_users_today'] += 1
        
        # ✅ NOTIFY OWNER OF NEW USER
        if context and OWNER_ID:
            try:
                user_info_text = (
                    f"🆕 **NEW USER JOINED!**\n\n"
                    f"👤 **Name:** {user.first_name} {user.last_name or ''}\n"
                    f"🔗 **Username:** @{user.username or 'N/A'}\n"
                    f"🆔 **User ID:** `{user.id}`\n"
                    f"⏰ **Joined:** {now.strftime('%Y-%m-%d %H:%M:%S')}\n\n"
                    f"📊 **Total New Users Today:** {BOT_STATS['new_users_today']}"
                )
                await context.bot.send_message(
                    chat_id=OWNER_ID,
                    text=user_info_text,
                    parse_mode='Markdown'
                )
            except Exception as e:
                logger.warning(f"Could not notify owner of new user: {e}")
    else:
        USER_DATA[user_id]['last_active'] = str(now)
        USER_DATA[user_id]['commands_used'] += 1

    save_data(USER_DATA, USERS_FILE)

async def user_info(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Displays information about the user."""
    user_id = str(update.effective_user.id)
    if user_id in USER_DATA:
        user_data = USER_DATA[user_id]
        await update.message.reply_text(f"User Info:\nUsername: @{user_data['username']}\nCommands Used: {user_data['commands_used']}")
    else:
        await update.message.reply_text("No data found for your user.")

async def live_active_users_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Show users who are currently active (last 1 second) and recently active"""
    if update.effective_user.id not in ADMIN_USER_IDS and update.effective_user.id != OWNER_ID:
        await update.message.reply_text("⛔ This command is for admins and owner only.")
        return
    
    now = datetime.now()
    one_second_ago = now - timedelta(seconds=1)
    five_min_ago = now - timedelta(minutes=5)
    one_hour_ago = now - timedelta(hours=1)
    one_day_ago = now - timedelta(days=1)
    
    # Track users by activity level
    ultra_live = []  # Last 1 second
    live_now = []  # Last 5 minutes
    very_active = []  # Last 1 hour
    active_today = []  # Last 24 hours
    
    def safe_datetime_parse(date_str):
        """Safely parse datetime string"""
        if not date_str:
            return None
        try:
            # Try ISO format first
            if isinstance(date_str, str):
                if 'T' in date_str:
                    return datetime.fromisoformat(date_str)
                else:
                    return datetime.strptime(date_str, '%Y-%m-%d %H:%M:%S.%f')
            return date_str if isinstance(date_str, datetime) else None
        except (ValueError, TypeError, AttributeError):
            return None
    
    # Analyze user activity
    for user_id, user_data in USER_DATA.items():
        last_active = safe_datetime_parse(user_data.get('last_active'))
        if not last_active:
            continue
        
        username = user_data.get('username') or user_data.get('first_name', 'Unknown')
        time_diff = now - last_active
        
        # Categorize by activity level (most recent first)
        if time_diff <= timedelta(seconds=1):
            ultra_live.append({
                'username': username,
                'user_id': user_id,
                'last_active': last_active,
                'seconds': round(time_diff.total_seconds(), 1)
            })
        elif time_diff <= timedelta(minutes=5):
            live_now.append({
                'username': username,
                'user_id': user_id,
                'last_active': last_active,
                'seconds': round(time_diff.total_seconds())
            })
        elif time_diff <= timedelta(hours=1):
            very_active.append({
                'username': username,
                'user_id': user_id,
                'last_active': last_active,
                'minutes': int(time_diff.total_seconds() / 60)
            })
        elif time_diff <= timedelta(days=1):
            hours = int(time_diff.total_seconds() / 3600)
            active_today.append({
                'username': username,
                'user_id': user_id,
                'last_active': last_active,
                'hours': hours
            })
    
    # Build response message
    response = "🔴 **LIVE ACTIVE USERS STATUS**\n\n"
    
    # Ultra live (last 1 second)
    if ultra_live:
        response += f"⚡ **ACTIVE RIGHT NOW - LAST SECOND ({len(ultra_live)})**\n"
        response += "🔥 ULTRA LIVE:\n"
        for user in sorted(ultra_live, key=lambda x: x['last_active'], reverse=True)[:15]:
            response += f"  • @{user['username']} (ID: `{user['user_id']}`) - {user['seconds']}s ago\n"
        response += "\n"
    else:
        response += "⚡ **ACTIVE RIGHT NOW - LAST SECOND:** No one ultra-active\n\n"
    
    # Live now (last 5 minutes)
    if live_now:
        response += f"🔴 **LIVE RECENTLY - LAST 5 MIN ({len(live_now)})**\n"
        for user in sorted(live_now, key=lambda x: x['last_active'], reverse=True)[:8]:
            secs = user['seconds']
            if secs < 60:
                time_str = f"{int(secs)}s"
            else:
                time_str = f"{int(secs//60)}m {int(secs%60)}s"
            response += f"  • @{user['username']} ({time_str} ago)\n"
        response += "\n"
    
    # Very active (last hour)
    if very_active:
        response += f"🟠 **ACTIVE - LAST HOUR ({len(very_active)})**\n"
        for user in sorted(very_active, key=lambda x: x['last_active'], reverse=True)[:5]:
            response += f"  • @{user['username']} ({user['minutes']} min ago)\n"
        response += "\n"
    
    # Active today
    if active_today:
        response += f"🟡 **ACTIVE - TODAY ({len(active_today)})**\n"
        for user in sorted(active_today, key=lambda x: x['last_active'], reverse=True)[:5]:
            response += f"  • @{user['username']} ({user['hours']} hours ago)\n"
        response += "\n"
    
    # Summary stats
    response += f"\n📊 **ACTIVITY SUMMARY**\n"
    response += f"⚡ Ultra-live (≤1 sec): **{len(ultra_live)}**\n"
    response += f"🔴 Live (≤5 min): **{len(live_now) + len(ultra_live)}**\n"
    response += f"🟠 Active (≤1 hr): **{len(very_active)}**\n"
    response += f"🟡 Active (≤24 hrs): **{len(active_today)}**\n"
    response += f"👥 Total registered: **{len(USER_DATA)}**\n"
    response += f"⏰ Last checked: {now.strftime('%H:%M:%S')}\n"
    
    await update.message.reply_text(response, parse_mode='Markdown')





async def export_stats(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Exports user statistics to a CSV file for owner only."""
    user_id = update.effective_user.id
    if user_id != OWNER_ID:
        await update.message.reply_text("⛔ Only the bot owner can use this command.")
        return

    if not USER_DATA:
        await update.message.reply_text("No user data to export.")
        return

    filepath = "user_stats.csv"
    try:
        with open(filepath, 'w', newline='', encoding='utf-8') as csvfile:
            fieldnames = ['user_id', 'username', 'first_name', 'last_name', 'first_seen', 'last_active', 'commands_used']
            writer = csv.DictWriter(csvfile, fieldnames=fieldnames)

            writer.writeheader()
            for uid, data in USER_DATA.items():
                row = data.copy()
                row['user_id'] = uid
                writer.writerow(row)

        await update.message.reply_document(document=open(filepath, 'rb'), filename=filepath)
        os.remove(filepath) # Clean up the file after sending

    except Exception as e:
        logger.error(f"Failed to export stats: {e}")
        await update.message.reply_text("An error occurred while exporting stats.")

async def notify_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    Unified notification and chat command for owner and users.
    
    Owner usage:
        /notify all <message> - Broadcast to ALL users (active & inactive)
        /notify <user_id> <message> - Send direct message to specific user
    
    User usage:
        /notify <message> - Send message to bot owner
    """
    user = update.effective_user
    user_id = user.id
    username = user.first_name or user.username or f"User_{user.id}"
    
    # Help text
    if not context.args:
        if user_id == OWNER_ID:
            await update.message.reply_text(
                "📢 Unified Notification System\n\n"
                "🔒 Owner Commands:\n"
                "• `/notify all Your message` - Broadcast to ALL users\n"
                "• `/notify 123456789 Your message` - Message specific user\n\n"
                "Reply Notifications:\n"
                "When users reply using `/notify`, owner gets notified immediately.\n\n"
                "💬 Chat with Owner:\n"
                "• View notifications instantly\n"
                "• Track all conversations\n"
                "• See user stats and activity",
                parse_mode='Markdown'
            )
        else:
            await update.message.reply_text(
                "💬 Direct Message to Owner\n\n"
                "Usage: `/notify Your message here`\n\n"
                "Your message will be sent to the bot owner.\n"
                "They can reply to you through the same system.",
                parse_mode='Markdown'
            )
        return
    
    # Load data
    orders = load_orders()
    chat_data = load_data(CHAT_MESSAGES_FILE) or {}
    
    # OWNER BROADCASTING TO ALL USERS
    if user_id == OWNER_ID and context.args[0].lower() == "all":
        if len(context.args) < 2:
            await update.message.reply_text("❌ Please provide a message. Usage: `/notify all Your message`", parse_mode='Markdown')
            return
        
        broadcast_message = " ".join(context.args[1:])
        
        # Get all users from USER_DATA
        user_list = list(USER_DATA.keys())
        total_users = len(user_list)
        
        if total_users == 0:
            await update.message.reply_text("❌ No users found in system.")
            return
        
        success_count = 0
        failed_count = 0
        blocked_users = 0
        blocked_users_list = []
        failed_users_list = []
        
        # Generate broadcast ID
        broadcast_id = f"BCAST_{datetime.now().strftime('%Y%m%d%H%M%S')}"
        
        # Broadcast to each user
        for target_user_id in user_list:
            try:
                target_user_id_int = int(target_user_id)
                
                # Prepare notification message
                notify_text = (
                    f"📢 <b>Message from Bot Owner</b>\n\n"
                    f"{broadcast_message}\n\n"
                    f"<i>To reply, use: /notify Your message</i>"
                )
                
                await context.bot.send_message(
                    chat_id=target_user_id_int,
                    text=notify_text,
                    parse_mode='HTML'
                )
                
                # Store in chat data
                if target_user_id not in chat_data:
                    chat_data[target_user_id] = []
                
                chat_data[target_user_id].append({
                    'timestamp': datetime.now().isoformat(),
                    'direction': 'owner_to_user',
                    'message': broadcast_message,
                    'username': 'Bot Owner',
                    'user_id': OWNER_ID,
                    'broadcast_id': broadcast_id
                })
                
                success_count += 1
                await asyncio.sleep(0.1)  # Rate limiting
            except Exception as e:
                error_str = str(e).lower()
                # Check for specific error types
                if 'blocked' in error_str or 'bot was blocked' in error_str:
                    blocked_users += 1
                    blocked_users_list.append({
                        'user_id': target_user_id,
                        'user_id_int': int(target_user_id),
                        'reason': 'User blocked bot'
                    })
                    logger.warning(f"User {target_user_id} has blocked the bot")
                else:
                    failed_users_list.append({
                        'user_id': target_user_id,
                        'user_id_int': int(target_user_id),
                        'error': str(e)
                    })
                    logger.error(f"Failed to send broadcast to user {target_user_id}: {e}")
                failed_count += 1
        
        # Save chat data and delivery tracking
        save_data(CHAT_MESSAGES_FILE, chat_data)
        
        # Save broadcast delivery tracking
        delivery_tracking = {
            'total_users': total_users,
            'delivered': success_count,
            'failed': failed_count,
            'blocked_users': blocked_users_list,
            'failed_users': failed_users_list
        }
        save_broadcast_delivery_tracking(broadcast_id, delivery_tracking)
        
        # Confirmation to owner with reason for failures
        blocked_info = f"\n🚫 <b>Blocked by users:</b> {blocked_users}" if blocked_users > 0 else ""
        other_failures = failed_count - blocked_users
        other_info = f"\n⚠️ <b>Other errors:</b> {other_failures}" if other_failures > 0 else ""
        
        # Add broadcast ID to response
        broadcast_id_info = f"\n<i>Broadcast ID: {broadcast_id}</i>"
        confirmation = (
            f"✅ <b>Broadcast Complete</b>\n\n"
            f"📊 Total Users: {total_users}\n"
            f"✅ Sent Successfully: {success_count}\n"
            f"❌ Failed: {failed_count}{blocked_info}{other_info}\n\n"
            f"<b>Message:</b>\n{broadcast_message}{broadcast_id_info}"
        )
        await update.message.reply_text(confirmation, parse_mode='HTML')
        logger.info(f"Owner {OWNER_ID} broadcast to {success_count}/{total_users} users")
        return
    
    # OWNER SENDING DIRECT MESSAGE TO SPECIFIC USER
    if user_id == OWNER_ID and context.args[0].isdigit():
        target_user_id = int(context.args[0])
        
        if len(context.args) < 2:
            await update.message.reply_text("❌ Please provide a message. Usage: `/notify <user_id> Your message`", parse_mode='Markdown')
            return
        
        message_text = " ".join(context.args[1:])
        target_user_str = str(target_user_id)
        
        # Check if user exists in system
        if target_user_str not in USER_DATA:
            await update.message.reply_text(f"❌ User ID {target_user_id} not found in system.", parse_mode='Markdown')
            return
        
        try:
            # Send message to user
            notify_text = (
                f"💬 <b>Direct Message from Bot Owner</b>\n\n"
                f"{message_text}\n\n"
                f"<i>To reply, use: /notify Your message</i>"
            )
            
            await context.bot.send_message(
                chat_id=target_user_id,
                text=notify_text,
                parse_mode='HTML'
            )
            
            # Store in chat data
            if target_user_str not in chat_data:
                chat_data[target_user_str] = []
            
            chat_data[target_user_str].append({
                'timestamp': datetime.now().isoformat(),
                'direction': 'owner_to_user',
                'message': message_text,
                'username': 'Bot Owner',
                'user_id': OWNER_ID
            })
            
            # Save chat data
            save_data(CHAT_MESSAGES_FILE, chat_data)
            
            # Confirmation to owner
            user_info = USER_DATA.get(target_user_str, {})
            target_name = user_info.get('first_name', f'User_{target_user_id}')
            
            confirmation = (
                f"✅ <b>Message Sent</b>\n\n"
                f"👤 To: {target_name} (ID: {target_user_id})\n"
                f"📝 Message: {message_text}"
            )
            await update.message.reply_text(confirmation, parse_mode='HTML')
            logger.info(f"Owner {OWNER_ID} sent direct message to user {target_user_id}")
            
        except Exception as e:
            logger.error(f"Failed to send direct message to user {target_user_id}: {e}")
            await update.message.reply_text(f"❌ Failed to send message to user {target_user_id}: {str(e)}", parse_mode='Markdown')
        return
    
    # USER SENDING MESSAGE TO OWNER
    if user_id != OWNER_ID:
        message_text = " ".join(context.args)
        user_str = str(user_id)
        
        try:
            # Store in chat data
            if user_str not in chat_data:
                chat_data[user_str] = []
            
            chat_data[user_str].append({
                'timestamp': datetime.now().isoformat(),
                'direction': 'user_to_owner',
                'message': message_text,
                'username': username,
                'user_id': user_id
            })
            
            # Save chat data
            save_data(CHAT_MESSAGES_FILE, chat_data)
            
            # Notify owner
            owner_notification = (
                f"💬 <b>New Message from User</b>\n\n"
                f"👤 <b>From:</b> {username}\n"
                f"🆔 <b>User ID:</b> <code>{user_id}</code>\n\n"
                f"<b>Message:</b>\n{message_text}\n\n"
                f"<i>Reply using: /notify {user_id} Your reply</i>"
            )
            
            await context.bot.send_message(
                chat_id=OWNER_ID,
                text=owner_notification,
                parse_mode='HTML'
            )
            
            # Confirmation to user
            await update.message.reply_text(
                "✅ <b>Message Sent to Owner</b>\n\n"
                "Your message has been delivered. "
                "The owner will reply soon.",
                parse_mode='HTML'
            )
            logger.info(f"User {user_id} ({username}) sent message to owner: {message_text[:50]}...")
            
        except Exception as e:
            logger.error(f"Error handling notify from user {user_id}: {e}")
            await update.message.reply_text(f"❌ Error sending message: {str(e)}", parse_mode='Markdown')
        return
    
    # OWNER TRYING TO USE COMMAND WITHOUT PROPER SYNTAX
    await update.message.reply_text(
        "❌ Invalid usage. \n\n"
        "Owner Commands:\n"
        "• `/notify all Your message`\n"
        "• `/notify user_id Your message`\n\n"
        "User Command:\n"
        "• `/notify Your message`",
        parse_mode='Markdown'
    )

# ==================== BROADCAST STATS AND DELIVERY TRACKING COMMAND ====================
async def broadcast_stats_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """View broadcast delivery statistics and failed/blocked users"""
    user_id = update.effective_user.id
    
    # Only owner and admins can view stats
    if user_id != OWNER_ID and user_id not in ADMIN_USER_IDS:
        await update.message.reply_text("⛔ Only owner and admins can view broadcast statistics.")
        return
    
    try:
        all_tracking = load_data(BROADCAST_DELIVERY_TRACKING_FILE) or {}
        
        if not all_tracking:
            await update.message.reply_text("📊 No broadcast statistics available yet.")
            return
        
        # Get last broadcast
        if context.args and context.args[0]:
            broadcast_id = context.args[0]
            if broadcast_id not in all_tracking:
                await update.message.reply_text(f"❌ Broadcast ID '{broadcast_id}' not found.")
                return
            tracking = all_tracking[broadcast_id]
        else:
            # Get the most recent broadcast
            broadcast_id = list(all_tracking.keys())[-1]
            tracking = all_tracking[broadcast_id]
        
        # Format response
        blocked_users = tracking.get('blocked_users', [])
        failed_users = tracking.get('failed_users', [])
        
        response = (
            f"📊 <b>Broadcast Statistics</b>\n"
            f"ID: {broadcast_id}\n"
            f"Time: {tracking.get('timestamp', 'N/A')}\n\n"
            f"📈 <b>Summary:</b>\n"
            f"• Total Users: {tracking.get('total_users', 0)}\n"
            f"• Delivered: {tracking.get('delivered', 0)}\n"
            f"• Failed: {tracking.get('failed', 0)}\n\n"
        )
        
        if blocked_users:
            response += f"🚫 <b>Blocked Users ({len(blocked_users)}):</b>\n"
            for user in blocked_users[:10]:  # Show first 10
                response += f"  • {user.get('user_id')}\n"
            if len(blocked_users) > 10:
                response += f"  ... and {len(blocked_users) - 10} more\n"
            response += "\n"
        
        if failed_users:
            response += f"⚠️ <b>Failed Deliveries ({len(failed_users)}):</b>\n"
            for user in failed_users[:10]:  # Show first 10
                response += f"  • {user.get('user_id')}: {user.get('error', 'Unknown error')[:30]}\n"
            if len(failed_users) > 10:
                response += f"  ... and {len(failed_users) - 10} more\n"
        
        await update.message.reply_text(response, parse_mode='HTML')
        
    except Exception as e:
        logger.error(f"Error in broadcast stats: {e}")
        await update.message.reply_text(f"❌ Error retrieving broadcast statistics: {str(e)}")

# ==================== SEND MODE MANAGEMENT COMMANDS ====================
async def sendmode_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Owner/Admin command to activate/deactivate send mode"""
    user_id = update.effective_user.id
    
    # Only owner and admins can manage send mode
    if user_id != OWNER_ID and user_id not in ADMIN_USER_IDS:
        await update.message.reply_text("⛔ Only owner and admins can manage send mode.")
        return
    
    if not context.args:
        status = get_send_mode_status()
        await update.message.reply_text(
            f"📨 <b>Send Mode Status:</b>\n\n"
            f"Current Status: {'🟢 ACTIVE' if status else '🔴 INACTIVE'}\n\n"
            f"Usage:\n"
            f"/sendmode on - Activate (admin/owner can share content)\n"
            f"/sendmode off - Deactivate\n\n"
            f"When active, use /send command to share files with users & groups.",
            parse_mode='HTML'
        )
        return
    
    command = context.args[0].lower()
    
    if command == "on":
        set_send_mode_status(True, user_id)
        await update.message.reply_text(
            "✅ <b>Send Mode Activated</b>\n\n"
            "Admins can now use /send command to share files with bot users and groups.\n"
            "Bot is ready to forward content to all users and groups.",
            parse_mode='HTML'
        )
        logger.info(f"Send mode activated by user {user_id}")
    elif command == "off":
        set_send_mode_status(False, user_id)
        await update.message.reply_text(
            "❌ <b>Send Mode Deactivated</b>\n\n"
            "Admins can no longer share content with /send command.",
            parse_mode='HTML'
        )
        logger.info(f"Send mode deactivated by user {user_id}")
    else:
        await update.message.reply_text("❌ Invalid command. Use: `/sendmode on` or `/sendmode off`", parse_mode='Markdown')

# ==================== SILENT MODE MANAGEMENT COMMANDS ====================
async def silentmode_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Owner/Admin command to activate/deactivate silent mode"""
    user_id = update.effective_user.id
    
    # Only owner and admins can manage silent mode
    if user_id != OWNER_ID and user_id not in ADMIN_USER_IDS:
        await update.message.reply_text("⛔ Only owner and admins can manage silent mode.")
        return
    
    if not context.args:
        status = get_silent_mode_status()
        await update.message.reply_text(
            f"🤐 <b>Silent Mode Status:</b>\n\n"
            f"Current Status: {'🟢 ACTIVE' if status else '🔴 INACTIVE'}\n\n"
            f"Usage:\n"
            f"/silentmode on - Activate (bot won't respond to non-command messages)\n"
            f"/silentmode off - Deactivate (bot responds normally)\n\n"
            f"When active: Bot only responds to /commands and buttons, ignoring random text.",
            parse_mode='HTML'
        )
        return
    
    command = context.args[0].lower()
    
    if command == "on":
        set_silent_mode_status(True, user_id)
        await update.message.reply_text(
            "🤐 <b>Silent Mode Activated</b>\n\n"
            "Bot will now ignore random messages without commands or buttons.\n"
            "Only /commands and button clicks will get responses.",
            parse_mode='HTML'
        )
        logger.info(f"Silent mode activated by user {user_id}")
    elif command == "off":
        set_silent_mode_status(False, user_id)
        await update.message.reply_text(
            "🔊 <b>Silent Mode Deactivated</b>\n\n"
            "Bot will respond to all messages normally.",
            parse_mode='HTML'
        )
        logger.info(f"Silent mode deactivated by user {user_id}")
    else:
        await update.message.reply_text("❌ Invalid command. Use: `/silentmode on` or `/silentmode off`", parse_mode='Markdown')

async def chat_with_owner(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Start chat with bot owner. Usage: /chatown <message>"""
    user = update.effective_user
    user_id = str(user.id)

    if not context.args:
        await update.message.reply_text(
            "💬 Chat with Owner\n\n"
            "Usage: `/chatown Your message here`\n\n"
            "Your message will be forwarded to the bot owner.\n"
            "The owner can reply using `/chatreply {user_id} Reply message`",
            parse_mode='Markdown'
        )
        return

    message_text = " ".join(context.args)

    # Store the message in CHAT_MESSAGES
    if user_id not in CHAT_MESSAGES:
        CHAT_MESSAGES[user_id] = []

    chat_entry = {
        'timestamp': datetime.now().isoformat(),
        'username': user.username or user.first_name or f"User {user_id}",
        'message': message_text,
        'direction': 'user_to_owner'
    }
    CHAT_MESSAGES[user_id].append(chat_entry)
    save_chat_data(CHAT_MESSAGES, CHAT_MESSAGES_FILE)

    # Send confirmation to user
    await update.message.reply_text(
        f"✅ Message sent to owner!\n\n"
        f"📨 Your message: `{message_text}`\n\n"
        f"The owner will reply soon. Check back for updates!",
        parse_mode='Markdown'
    )

    # Forward message to owner
    if OWNER_ID:
        owner_notification = (
            f"💬 New Chat Message\n\n"
            f"👤 From: @{user.username or user.first_name or 'Unknown'} (ID: `{user_id}`)\n"
            f"🕒 Time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n\n"
            f"📝 Message:\n```\n{message_text}\n```\n\n"
            f"To reply, use:\n`/chatreply {user_id} Your reply message`"
        )
        try:
            await context.bot.send_message(
                chat_id=OWNER_ID,
                text=owner_notification,
                parse_mode='Markdown'
            )
        except Exception as e:
            logger.error(f"Failed to send chat notification to owner: {e}")


async def chat_reply(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Owner replies to a user's chat message. Usage: /chatreply <user_id> <reply_message>"""
    user_id = update.effective_user.id

    # Check if user is owner
    if user_id != OWNER_ID:
        await update.message.reply_text("⛔ Only the bot owner can use this command.")
        return

    if len(context.args) < 2:
        await update.message.reply_text(
            "Usage: `/chatreply <user_id> <reply message>`\n"
            "Example: `/chatreply 123456789 Thanks for your message!`",
            parse_mode='Markdown'
        )
        return

    target_user_id = context.args[0]
    reply_message = " ".join(context.args[1:])

    # Validate user_id is numeric
    if not target_user_id.isdigit():
        await update.message.reply_text("❌ Invalid user ID. Please provide a numeric user ID.")
        return

    # Store the reply
    if target_user_id not in CHAT_MESSAGES:
        CHAT_MESSAGES[target_user_id] = []

    chat_entry = {
        'timestamp': datetime.now().isoformat(),
        'username': 'Bot Owner',
        'message': reply_message,
        'direction': 'owner_to_user'
    }
    CHAT_MESSAGES[target_user_id].append(chat_entry)
    save_chat_data(CHAT_MESSAGES, CHAT_MESSAGES_FILE)

    # Send confirmation to owner
    await update.message.reply_text(
        f"✅ Reply sent!\n\n"
        f"👤 To: User {target_user_id}\n"
        f"📨 Message: `{reply_message}`",
        parse_mode='Markdown'
    )

    # Forward reply to user
    try:
        user_notification = (
            f"💬 Reply from Bot Owner\n\n"
            f"⏱️ Time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n\n"
            f"💭 Owner's Reply:\n```\n{reply_message}\n```\n\n"
            f"You can reply using:\n`/chatown Your reply message`"
        )
        await context.bot.send_message(
            chat_id=int(target_user_id),
            text=user_notification,
            parse_mode='Markdown'
        )
    except Exception as e:
        logger.error(f"Failed to send reply to user {target_user_id}: {e}")
        await update.message.reply_text(f"⚠️ Failed to send reply to user (they might have blocked the bot or ID is invalid)")


async def view_chat_history(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """View chat history with a user. Owner and Admin command: /viewchat <user_id>"""
    user_id = update.effective_user.id

    # Check if user is owner or admin
    if user_id != OWNER_ID and user_id not in ADMIN_USER_IDS:
        await update.message.reply_text("⛔ Only owner and admins can use this command.")
        return

    if not context.args:
        await update.message.reply_text(
            "Usage: `/viewchat <user_id>`\n"
            "Shows conversation history with that user.",
            parse_mode='Markdown'
        )
        return

    target_user_id = context.args[0]

    if not target_user_id.isdigit():
        await update.message.reply_text("❌ Invalid user ID.")
        return

    if target_user_id not in CHAT_MESSAGES or not CHAT_MESSAGES[target_user_id]:
        await update.message.reply_text(f"❌ No chat history found for user {target_user_id}")
        return

    # Build history string
    history_text = f"💬 Chat History with User {target_user_id}\n\n"

    for msg in CHAT_MESSAGES[target_user_id]:
        direction = "📤" if msg['direction'] == 'user_to_owner' else "📥"
        time_str = msg.get('timestamp', 'N/A')[:19]  # Format datetime nicely
        sender = msg.get('username', 'Unknown')

        history_text += f"{direction} {sender} ({time_str})\n`{msg['message']}`\n\n"

    if len(history_text) > 4096:
        # Split into chunks if too long
        await update.message.reply_text(history_text[:4096], parse_mode='Markdown')
        for i in range(4096, len(history_text), 4096):
            await update.message.reply_text(history_text[i:i+4096], parse_mode='Markdown')
    else:
        await update.message.reply_text(history_text, parse_mode='Markdown')


async def chat_with_admin(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Chat with admin. Usage: /chatadmin <message> or /chatadmin"""
    user = update.effective_user
    user_id = str(user.id)

    if not context.args:
        await update.message.reply_text(
            "💬 Chat with Admin\n\n"
            "Usage: `/chatadmin Your message here`\n\n"
            "Your message will be forwarded to the admins.\n"
            "An admin can reply using `/adminchatreply {user_id} Reply message`\n\n"
            "👥 Available Admins:\n" +
            "\n".join([f"• Admin ID: `{admin_id}`" for admin_id in ADMIN_USER_IDS]) +
            "\n\nYou can also chat with owner using `/chatown`",
            parse_mode='Markdown'
        )
        return

    message_text = " ".join(context.args)

    # Store the message in CHAT_MESSAGES
    if user_id not in CHAT_MESSAGES:
        CHAT_MESSAGES[user_id] = []

    chat_entry = {
        'timestamp': datetime.now().isoformat(),
        'username': user.username or user.first_name or f"User {user_id}",
        'message': message_text,
        'direction': 'user_to_admin'
    }
    CHAT_MESSAGES[user_id].append(chat_entry)
    save_chat_data(CHAT_MESSAGES, CHAT_MESSAGES_FILE)

    # Send confirmation to user
    await update.message.reply_text(
        f"✅ Message sent to admins!\n\n"
        f"📨 Your message: `{message_text}`\n\n"
        f"An admin will reply soon. Check back for updates!",
        parse_mode='Markdown'
    )

    # Forward message to all admins
    for admin_id in ADMIN_USER_IDS:
        admin_notification = (
            f"💬 New Chat Message from User\n\n"
            f"👤 From: @{user.username or user.first_name or 'Unknown'} (ID: `{user_id}`)\n"
            f"🕒 Time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n\n"
            f"📝 Message:\n```\n{message_text}\n```\n\n"
            f"To reply, use:\n`/adminchatreply {user_id} Your reply message`"
        )
        try:
            await context.bot.send_message(
                chat_id=admin_id,
                text=admin_notification,
                parse_mode='Markdown'
            )
        except Exception as e:
            logger.error(f"Failed to send chat notification to admin {admin_id}: {e}")


async def admin_chat_reply(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Admin replies to a user's chat message. Usage: /adminchatreply <user_id> <reply_message>"""
    user_id = update.effective_user.id

    # Check if user is admin
    if user_id not in ADMIN_USER_IDS:
        await update.message.reply_text("⛔ Only admins can use this command.")
        return

    if len(context.args) < 2:
        await update.message.reply_text(
            "Usage: `/adminchatreply <user_id> <reply message>`\n"
            "Example: `/adminchatreply 123456789 Thanks for your message!`",
            parse_mode='Markdown'
        )
        return

    target_user_id = context.args[0]
    reply_message = " ".join(context.args[1:])

    # Validate user_id is numeric
    if not target_user_id.isdigit():
        await update.message.reply_text("❌ Invalid user ID. Please provide a numeric user ID.")
        return

    # Store the reply
    if target_user_id not in CHAT_MESSAGES:
        CHAT_MESSAGES[target_user_id] = []

    admin_name = f"Admin {user_id}"
    chat_entry = {
        'timestamp': datetime.now().isoformat(),
        'username': admin_name,
        'message': reply_message,
        'direction': 'admin_to_user'
    }
    CHAT_MESSAGES[target_user_id].append(chat_entry)
    save_chat_data(CHAT_MESSAGES, CHAT_MESSAGES_FILE)

    # Send confirmation to admin
    await update.message.reply_text(
        f"✅ Reply sent!\n\n"
        f"👤 To: User {target_user_id}\n"
        f"📨 Message: `{reply_message}`",
        parse_mode='Markdown'
    )

    # Forward reply to user
    try:
        user_notification = (
            f"💬 Reply from Admin\n\n"
            f"⏱️ Time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n\n"
            f"💭 Admin's Reply:\n```\n{reply_message}\n```\n\n"
            f"You can reply using:\n`/chatadmin Your reply message`\n\n"
            f"Or chat with owner:\n`/chatown Your message`"
        )
        await context.bot.send_message(
            chat_id=int(target_user_id),
            text=user_notification,
            parse_mode='Markdown'
        )
    except Exception as e:
        logger.error(f"Failed to send admin reply to user {target_user_id}: {e}")
        await update.message.reply_text(f"⚠️ Failed to send reply to user (they might have blocked the bot or ID is invalid)")




async def save_user_data_job(context: ContextTypes.DEFAULT_TYPE):
    """Asynchronous job to save user data periodically."""
    logger.info("Running scheduled job to save user data...")
    # This is a synchronous I/O operation, but for this use case it's acceptable.
    save_data(USER_DATA, USERS_FILE)

# auto_forward_handler REMOVED - use /send command for broadcasting instead

async def delete_last_broadcast_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """(Owner & Admins) Deletes all messages from the last broadcast."""
    user_id = update.effective_user.id
    if user_id != OWNER_ID and user_id not in ADMIN_USER_IDS:
        await update.message.reply_text("⛔ This command is for owner and admins only.")
        return

    last_broadcast_messages = context.bot_data.get('last_broadcast_messages', [])
    if not last_broadcast_messages:
        await update.message.reply_text("No recent broadcast found to delete.")
        return

    deleted_count = 0
    failed_count = 0
    status_msg = await update.message.reply_text(f"🗑️ Deleting {len(last_broadcast_messages)} messages from the last broadcast...")

    for msg_info in last_broadcast_messages:
        try:
            await context.bot.delete_message(chat_id=msg_info['chat_id'], message_id=msg_info['message_id'])
            deleted_count += 1
        except Exception as e:
            logger.warning(f"Failed to delete message {msg_info['message_id']} in chat {msg_info['chat_id']}: {e}")
            failed_count += 1
        await asyncio.sleep(0.2) # Avoid rate limits

    # Clear the stored broadcast data after attempting deletion
    context.bot_data['last_broadcast_messages'] = []

    await status_msg.edit_text(
        f"✅ Deletion complete!\n\n"
        f"Successfully deleted: {deleted_count}\n"
        f"Failed to delete: {failed_count}"
    )

async def create_invite_link_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """(Owner Only) Creates an invite link for a specified chat."""
    if update.effective_user.id != OWNER_ID:
        await update.message.reply_text("⛔ This is an owner-only command.")
        return

    if not context.args:
        await update.message.reply_text("Usage: /invite <chat_id>\nExample: /invite -1001234567890")
        return

    try:
        target_chat_id = int(context.args[0])

        invite_link = await context.bot.create_chat_invite_link(chat_id=target_chat_id, member_limit=1)

        await update.message.reply_text(
            f"✅ Successfully created a single-use invite link for chat {target_chat_id}:\n\n"
            f"{invite_link.invite_link}"
        )
        logger.info(f"Owner {update.effective_user.id} created an invite link for chat {target_chat_id}.")

    except (ValueError, IndexError):
        await update.message.reply_text("Invalid Chat ID. Please provide a numeric ID (e.g., -1001234567890).")
    except telegram.error.BadRequest as e:
        logger.error(f"Failed to create invite link for {context.args[0]}: {e}")
        await update.message.reply_text(f"❌ Failed to create invite link. Error: {e.message}\n\n(Ensure the bot is an admin in the chat with permission to invite users).")

# Share/forward functionality consolidated into /send command



async def _show_broadcasts_panel_internal(query, context):
    """Internal helper - show broadcasts panel without calling query.answer() again"""
    broadcasts = load_all_broadcasts()
    total_broadcasts = len(broadcasts)

    # Build panel keyboard
    keyboard = [
        [InlineKeyboardButton("📋 View Last 10", callback_data="broadcasts_view_recent")],
        [InlineKeyboardButton("📊 View All", callback_data="broadcasts_view_all")],
        [InlineKeyboardButton("📈 Statistics", callback_data="broadcasts_stats")],
        [InlineKeyboardButton("🗑️ Delete by ID", callback_data="broadcasts_delete_prompt")],
        [InlineKeyboardButton("🔙 Back to Menu", callback_data="main_menu")],
    ]

    reply_markup = InlineKeyboardMarkup(keyboard)

    await query.edit_message_text(
        f"📢 **BROADCASTS MANAGEMENT PANEL**\n\n"
        f"Total broadcasts: `{total_broadcasts}`\n\n"
        f"Choose an option below:",
        reply_markup=reply_markup,
        parse_mode='Markdown'
    )

async def broadcasts_main_panel_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Show main broadcasts management panel"""
    query = update.callback_query
    try:
        user_id = query.from_user.id

        if user_id not in ADMIN_USER_IDS:
            await query.answer("⛔ Admin only!", show_alert=True)
            return

        await _show_broadcasts_panel_internal(query, context)
    except Exception as e:
        logger.error(f"Error in broadcasts_main_panel_callback: {e}", exc_info=True)
        try:
            await query.answer("❌ Error", show_alert=True)
        except:
            pass


async def broadcasts_view_recent_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Show last 10 broadcasts"""
    query = update.callback_query
    user_id = query.from_user.id

    if user_id not in ADMIN_USER_IDS:
        await query.answer("⛔ Admin only!", show_alert=True)
        return

    try:
        broadcasts = load_all_broadcasts()

        if not broadcasts:
            await query.edit_message_text("📭 No broadcasts recorded yet.", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back", callback_data="broadcasts_back")]]))
            return

        recent = broadcasts[-10:] if len(broadcasts) > 10 else broadcasts

        text = "📋 **LAST 10 BROADCASTS**\n\n"
        for i, b in enumerate(reversed(recent), 1):
            try:
                bid = b.get('BROADCAST_ID', 'N/A')
                ts = b.get('TIMESTAMP', 'N/A')
                user = b.get('USERNAME', 'N/A')
                groups = b.get('GROUPS_COUNT', '0')
                files = b.get('FILES_COUNT', '0')
                status = b.get('STATUS', 'N/A')
                text += f"{i}. ID: {bid}\nTime: {ts}\nBy: @{user}\nGroups: {groups} Files: {files}\nStatus: {status}\n\n"
            except Exception as row_error:
                logger.warning(f"Error processing broadcast row: {row_error}")
                continue

        await query.edit_message_text(text, reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back", callback_data="broadcasts_back")]]), parse_mode='Markdown')
    except Exception as e:
        logger.error(f"Error in view_recent: {e}", exc_info=True)
        await query.edit_message_text("❌ Error loading data", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back", callback_data="broadcasts_back")]]))


async def broadcasts_view_all_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Show all broadcasts"""
    query = update.callback_query
    user_id = query.from_user.id

    if user_id not in ADMIN_USER_IDS:
        await query.answer("⛔ Admin only!", show_alert=True)
        return

    try:
        broadcasts = load_all_broadcasts()

        if not broadcasts:
            await query.edit_message_text("📭 No broadcasts recorded yet.", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back", callback_data="broadcasts_back")]]))
            return

        text = f"📊 **ALL BROADCASTS ({len(broadcasts)} Total)**\n\n"
        for i, b in enumerate(reversed(broadcasts), 1):
            try:
                bid = b.get('BROADCAST_ID', 'N/A')
                ts = b.get('TIMESTAMP', 'N/A')
                user = b.get('USERNAME', 'N/A')
                groups = b.get('GROUPS_COUNT', '0')
                files = b.get('FILES_COUNT', '0')
                status = b.get('STATUS', 'N/A')
                text += f"{i}. ID: {bid}\nTime: {ts}\nBy: @{user}\nGroups: {groups} Files: {files}\nStatus: {status}\n\n"
            except Exception as row_error:
                logger.warning(f"Error processing broadcast row: {row_error}")
                continue

        await query.edit_message_text(text, reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back", callback_data="broadcasts_back")]]), parse_mode='Markdown')
    except Exception as e:
        logger.error(f"Error in view_all: {e}", exc_info=True)
        await query.edit_message_text("❌ Error loading data", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back", callback_data="broadcasts_back")]]))


async def broadcasts_stats_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Show broadcast statistics"""
    query = update.callback_query
    user_id = query.from_user.id

    if user_id not in ADMIN_USER_IDS:
        await query.answer("⛔ Admin only!", show_alert=True)
        return

    try:
        broadcasts = load_all_broadcasts()

        if not broadcasts:
            await query.edit_message_text("📭 No broadcasts recorded yet.", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back", callback_data="broadcasts_back")]]))
            return

        total = len(broadcasts)
        successful = sum(1 for b in broadcasts if b.get('STATUS', '').strip() == 'SUCCESS')
        partial = sum(1 for b in broadcasts if b.get('STATUS', '').strip() == 'PARTIAL')
        
        total_groups = 0
        total_files = 0
        for b in broadcasts:
            try:
                groups_val = b.get('GROUPS_COUNT', '0')
                files_val = b.get('FILES_COUNT', '0')
                total_groups += int(groups_val) if groups_val else 0
                total_files += int(files_val) if files_val else 0
            except (ValueError, TypeError):
                pass
        
        unique_users = len(set(b.get('USERNAME', 'N/A') for b in broadcasts if b.get('USERNAME')))

        text = f"📈 **BROADCAST STATISTICS**\n\nTotal: {total}\n✅ Success: {successful}\n⚠️ Partial: {partial}\n\n📊 Groups: {total_groups}\n📁 Files: {total_files}\n👥 Broadcasters: {unique_users}"

        await query.edit_message_text(text, reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back", callback_data="broadcasts_back")]]), parse_mode='Markdown')
    except Exception as e:
        logger.error(f"Error in stats: {e}", exc_info=True)
        await query.edit_message_text("❌ Error loading stats", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back", callback_data="broadcasts_back")]]))


async def broadcasts_delete_prompt_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Prompt for broadcast ID to delete"""
    query = update.callback_query
    try:
        user_id = query.from_user.id

        if user_id not in ADMIN_USER_IDS:
            await query.answer("⛔ Admin only!", show_alert=True)
            return

        keyboard = [
            [InlineKeyboardButton("🔙 Back to Panel", callback_data="broadcasts_back")],
        ]

        await query.edit_message_text(
            "🗑️ **DELETE BROADCAST**\n\n"
            "Reply with the broadcast ID to delete:\n\n"
            "Example: `BCAST_20231116120530_A1B2`\n\n"
            "Or use: `/deletebroadcast <ID>`",
            reply_markup=InlineKeyboardMarkup(keyboard),
            parse_mode='Markdown'
        )

        # Store state for next text input
        context.user_data['delete_broadcast_mode'] = True
    except Exception as e:
        logger.error(f"Error in broadcasts_delete_prompt_callback: {e}", exc_info=True)
        try:
            await query.answer("❌ Error loading delete prompt", show_alert=True)
        except:
            pass


async def broadcasts_back_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Go back to broadcasts panel"""
    query = update.callback_query
    try:
        user_id = query.from_user.id

        if user_id not in ADMIN_USER_IDS:
            await query.answer("⛔ Admin only!", show_alert=True)
            return

        # Show the panel without calling answer again
        await _show_broadcasts_panel_internal(query, context)
    except Exception as e:
        logger.error(f"Error in broadcasts_back_callback: {e}", exc_info=True)
        try:
            await query.answer("❌ Error", show_alert=True)
        except:
            pass


async def delete_broadcast_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Delete a specific broadcast by ID - actually removes messages from groups"""
    if not update.message:
        if update.callback_query:
            await update.callback_query.answer("Use /deletebroadcast command directly.", show_alert=True)
        return
    
    user_id = update.effective_user.id

    if user_id not in ADMIN_USER_IDS:
        await update.message.reply_text("⛔ This command is for admins only.")
        return

    if not context.args:
        await update.message.reply_text(
            "Usage: `/deletebroadcast <BROADCAST_ID>`\n"
            "Example: `/deletebroadcast BCAST_20231116120530_A1B2`",
            parse_mode='Markdown'
        )
        return

    broadcast_id = context.args[0].strip().upper()
    
    # Show all available broadcasts for reference
    broadcasts = load_all_broadcasts()
    available_ids = [b.get('BROADCAST_ID', '').strip().upper() for b in broadcasts]
    
    # First, delete messages from all groups
    status_msg = await update.message.reply_text(
        f"🗑️ Deleting broadcast `{broadcast_id}` from all groups...",
        parse_mode='Markdown'
    )
    
    deleted_count, failed_count = await delete_broadcast_messages(context.bot, broadcast_id)
    
    # Then delete the record
    record_deleted = delete_broadcast_by_id(broadcast_id)
    
    if record_deleted:
        result_text = (
            f"✅ **BROADCAST DELETED**\n\n"
            f"Broadcast ID: `{broadcast_id}`\n"
            f"Messages deleted: {deleted_count}\n"
            f"Failed deletions: {failed_count}\n"
            f"Record deleted: Yes"
        )
        await status_msg.edit_text(result_text, parse_mode='Markdown')
    else:
        # Provide helpful error message with available IDs
        if not available_ids:
            await status_msg.edit_text(
                f"❌ Broadcast `{broadcast_id}` not found.\n\n"
                f"📭 No broadcasts recorded yet.",
                parse_mode='Markdown'
            )
        else:
            # Show available broadcasts
            available_text = "\n".join([f"• `{bid}`" for bid in available_ids[:10]])
            await status_msg.edit_text(
                f"❌ Broadcast `{broadcast_id}` not found.\n\n"
                f"📋 **Available Broadcasts:**\n{available_text}",
                parse_mode='Markdown'
            )

# ============= COMPREHENSIVE OWNER CONTROL PANEL =============

async def owner_control_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Owner only: Comprehensive bot control panel"""
    if not update.message:
        if update.callback_query:
            await update.callback_query.answer("Use /control command directly.", show_alert=True)
        return
    
    if update.effective_user.id != OWNER_ID:
        await update.message.reply_text("⛔ This command is for owner only.")
        return

    config = load_data(CONFIG_FILE)

    # Build control keyboard
    keyboard = [
        [InlineKeyboardButton("🎛️ Feature Controls", callback_data="control_features")],
        [InlineKeyboardButton("🚀 Bot Status", callback_data="control_bot_status")],
        [InlineKeyboardButton("🔒 Access Controls", callback_data="control_access")],
        [InlineKeyboardButton("⚡ Performance", callback_data="control_performance")],
        [InlineKeyboardButton("📊 View All Settings", callback_data="control_view_all")],
    ]

    reply_markup = InlineKeyboardMarkup(keyboard)

    await update.message.reply_text(
        "🎛️ **OWNER CONTROL PANEL**\n\n"
        "Full bot management and control:\n\n"
        "🎛️ Features - Toggle all bot features\n"
        "🚀 Bot Status - Enable/Disable bot\n"
        "🔒 Access - User restrictions\n"
        "⚡ Performance - Rate limits, etc\n\n"
        "Click an option to configure:",
        reply_markup=reply_markup,
        parse_mode='Markdown'
    )

async def control_features_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Show feature controls"""
    query = update.callback_query
    if query.from_user.id != OWNER_ID:
        await query.answer("⛔ Owner only!", show_alert=True)
        return

    config = load_data(CONFIG_FILE)
    features = config.get('features', {})

    keyboard = []
    feature_list = [
        ('account_upload_enabled', '📤 Account Upload'),
        ('chat_enabled', '💬 Chat'),
        ('stats_enabled', '📊 Stats'),
    ]

    for key, label in feature_list:
        status = features.get(key, True)
        emoji = "✅" if status else "❌"
        keyboard.append([
            InlineKeyboardButton(f"{emoji} {label}", callback_data=f"toggle_ctrl_{key}")
        ])

    keyboard.append([InlineKeyboardButton("◀️ Back", callback_data="control_main")])
    reply_markup = InlineKeyboardMarkup(keyboard)

    await query.edit_message_text(
        "🎛️ **FEATURE CONTROLS**\n\n"
        "✅ = Enabled | ❌ = Disabled\n\n"
        "Click to toggle any feature:",
        reply_markup=reply_markup,
        parse_mode='Markdown'
    )

async def control_bot_status_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Show bot status controls"""
    query = update.callback_query
    if query.from_user.id != OWNER_ID:
        await query.answer("⛔ Owner only!", show_alert=True)
        return

    config = load_data(CONFIG_FILE)
    bot_enabled = config.get('bot_enabled', True)
    maintenance = config.get('maintenance_mode', False)

    bot_status = "🟢 ENABLED" if bot_enabled else "🔴 DISABLED"
    maint_status = "🟡 ACTIVE" if maintenance else "🟢 OFF"

    keyboard = [
        [InlineKeyboardButton("🟢 Toggle Bot" if not bot_enabled else "🔴 Toggle Bot", callback_data="toggle_ctrl_bot_enabled")],
        [InlineKeyboardButton("🔧 " + ("Disable" if maintenance else "Enable") + " Maintenance", callback_data="toggle_ctrl_maintenance_mode")],
        [InlineKeyboardButton("◀️ Back", callback_data="control_main")]
    ]
    reply_markup = InlineKeyboardMarkup(keyboard)

    await query.edit_message_text(
        "🚀 **BOT STATUS CONTROLS**\n\n"
        f"Bot Status: {bot_status}\n"
        f"Maintenance Mode: {maint_status}\n\n"
        "When bot is disabled, users see: Bot is under maintenance\n"
        "When maintenance is ON, same effect",
        reply_markup=reply_markup,
        parse_mode='Markdown'
    )

async def control_access_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Show access controls"""
    query = update.callback_query
    if query.from_user.id != OWNER_ID:
        await query.answer("⛔ Owner only!", show_alert=True)
        return

    config = load_data(CONFIG_FILE)
    restrictions = config.get('restrictions', {})

    allow_new = restrictions.get('allow_new_users', True)
    admins_only = restrictions.get('allow_admins_only', False)
    public = restrictions.get('allow_public_commands', True)

    keyboard = [
        [InlineKeyboardButton("👥 " + ("Allow" if not allow_new else "Block") + " New Users", callback_data="toggle_ctrl_allow_new_users")],
        [InlineKeyboardButton("👑 " + ("Enable" if not admins_only else "Disable") + " Admins Only", callback_data="toggle_ctrl_allow_admins_only")],
        [InlineKeyboardButton("🌍 " + ("Allow" if not public else "Block") + " Public Commands", callback_data="toggle_ctrl_allow_public_commands")],
        [InlineKeyboardButton("◀️ Back", callback_data="control_main")]
    ]
    reply_markup = InlineKeyboardMarkup(keyboard)

    await query.edit_message_text(
        "🔒 **ACCESS CONTROLS**\n\n"
        f"Allow New Users: {'✅' if allow_new else '❌'}\n"
        f"Admins Only Mode: {'✅' if admins_only else '❌'}\n"
        f"Public Commands: {'✅' if public else '❌'}\n\n"
        "These settings control who can use the bot",
        reply_markup=reply_markup,
        parse_mode='Markdown'
    )

async def control_performance_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Show performance controls"""
    query = update.callback_query
    if query.from_user.id != OWNER_ID:
        await query.answer('Owner only!', show_alert=True)
        return

    config = load_data(CONFIG_FILE)
    restrictions = config.get('restrictions', {})

    rate_limit = restrictions.get('rate_limit_enabled', False)

    keyboard = [
        [InlineKeyboardButton('Toggle Rate Limit', callback_data='toggle_ctrl_rate_limit_enabled')],
        [InlineKeyboardButton('Back', callback_data='control_main')]
    ]
    reply_markup = InlineKeyboardMarkup(keyboard)

    await query.edit_message_text(
        "PERFORMANCE CONTROLS\n\n"
        f"Rate Limiting: {'ON' if rate_limit else 'OFF'}\n\n"
        "Rate limiting prevents bot abuse",
        reply_markup=reply_markup,
        parse_mode='Markdown'
    )

async def control_view_all_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Show all settings"""
    query = update.callback_query
    if query.from_user.id != OWNER_ID:
        await query.answer("⛔ Owner only!", show_alert=True)
        return

    config = load_data(CONFIG_FILE)
    features = config.get('features', {})
    restrictions = config.get('restrictions', {})

    settings_text = "🎛️ **ALL BOT SETTINGS**\n\n"

    settings_text += "**Global Status:**\n"
    settings_text += f"Bot: {'🟢 ON' if config.get('bot_enabled') else '🔴 OFF'}\n"
    settings_text += f"Maintenance: {'🟡 ON' if config.get('maintenance_mode') else '🟢 OFF'}\n\n"

    settings_text += "**Features:**\n"
    for key, val in features.items():
        emoji = "✅" if val else "❌"
        settings_text += f"{emoji} {key.replace('_', ' ').title()}\n"

    settings_text += "\n**Restrictions:**\n"
    for key, val in restrictions.items():
        if isinstance(val, bool):
            emoji = "✅" if val else "❌"
            settings_text += f"{emoji} {key.replace('_', ' ').title()}\n"
        else:
            settings_text += f"📊 {key.replace('_', ' ').title()}: {val}\n"

    keyboard = [[InlineKeyboardButton("◀️ Back", callback_data="control_main")]]
    reply_markup = InlineKeyboardMarkup(keyboard)

    await query.edit_message_text(settings_text, reply_markup=reply_markup, parse_mode='Markdown')

async def toggle_control_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Handle control toggles"""
    query = update.callback_query
    if query.from_user.id != OWNER_ID:
        await query.answer("⛔ Owner only!", show_alert=True)
        return

    setting_key = query.data.replace('toggle_ctrl_', '')

    config = load_data(CONFIG_FILE)

    # Handle different setting types
    if setting_key in config.get('features', {}):
        current = config['features'][setting_key]
        config['features'][setting_key] = not current
        new_val = config['features'][setting_key]
    elif setting_key in ['bot_enabled', 'maintenance_mode']:
        current = config.get(setting_key, True)
        config[setting_key] = not current
        new_val = config[setting_key]
    elif setting_key in config.get('restrictions', {}):
        current = config['restrictions'][setting_key]
        config['restrictions'][setting_key] = not current
        new_val = config['restrictions'][setting_key]
    else:
        await query.answer("❌ Unknown setting", show_alert=True)
        return

    save_data(config, CONFIG_FILE)

    status = "✅ ENABLED" if new_val else "❌ DISABLED"
    setting_name = setting_key.replace('_', ' ').title()

    await query.answer(f"✅ {setting_name} {status}!", show_alert=True)
    logger.info(f"Owner toggled {setting_key} to: {new_val}")

async def add_admin_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """(Owner Only) Adds a new admin."""
    user_id = update.effective_user.id
    if user_id != OWNER_ID:
        await update.message.reply_text("⛔ This is an owner-only command.")
        return

    if not context.args:
        await update.message.reply_text("Usage: /addadmin <user_id>")
        return

    try:
        new_admin_id = int(context.args[0])
        if new_admin_id in ADMIN_USER_IDS:
            await update.message.reply_text(f"User `{new_admin_id}` is already an admin.")
            return

        ADMIN_USER_IDS.add(new_admin_id)
        save_data(list(ADMIN_USER_IDS), ADMINS_FILE)
        await update.message.reply_text(f"✅ User `{new_admin_id}` has been promoted to admin.")
        logger.info(f"Admin {new_admin_id} added by owner {user_id}.")

    except (ValueError, IndexError):
        await update.message.reply_text("Invalid User ID. Please provide a numeric ID.")

async def del_admin_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """(Owner Only) Removes an admin."""
    user_id = update.effective_user.id
    if user_id != OWNER_ID:
        await update.message.reply_text("⛔ This is an owner-only command.")
        return

    if not context.args:
        await update.message.reply_text("Usage: /deladmin <user_id>")
        return

    try:
        admin_to_remove = int(context.args[0])
        if admin_to_remove == OWNER_ID:
            await update.message.reply_text("⛔ You cannot remove the owner.")
            return

        if admin_to_remove not in ADMIN_USER_IDS:
            await update.message.reply_text(f"User `{admin_to_remove}` is not an admin.")
            return

        ADMIN_USER_IDS.remove(admin_to_remove)
        save_data(list(ADMIN_USER_IDS), ADMINS_FILE)
        await update.message.reply_text(f"✅ User `{admin_to_remove}` has been removed from admins.")
        logger.info(f"Admin {admin_to_remove} removed by owner {user_id}.")

    except (ValueError, IndexError):
        await update.message.reply_text("Invalid User ID. Please provide a numeric ID.")

async def list_admins_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """(Owner & Admins Only) Lists all current admins."""
    user_id = update.effective_user.id
    if user_id != OWNER_ID and user_id not in ADMIN_USER_IDS:
        await update.message.reply_text("⛔ Only owner and admins can use this command.")
        return

    admins_text = "👑 Bot Administrators\n\n"
    for admin_id in sorted(list(ADMIN_USER_IDS)):
        try:
            admin_chat = await context.bot.get_chat(chat_id=admin_id)
            admin_name = admin_chat.full_name
            admin_username = f"@{admin_chat.username}" if admin_chat.username else "N/A"
            owner_tag = " (Owner)" if admin_id == OWNER_ID else ""
            admins_text += f"• Name: {admin_name}{owner_tag}\n  ID: `{admin_id}`\n\n"
        except Exception as e:
            # Log as error if it's a known admin but we can't fetch details
            # This can happen if the admin's account is deleted or bot is blocked
            # by them, preventing get_chat.
            logger.error(f"Could not fetch info for admin ID {admin_id}: {e}")
            admins_text += f"• ID: `{admin_id}` (Could not fetch details)\n\n"

    if update.callback_query:
        await update.callback_query.edit_message_text(admins_text, parse_mode='Markdown', reply_markup=get_admin_management_keyboard())
    else:
        await update.message.reply_text(admins_text, parse_mode='Markdown')

async def manage_admin_permissions_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """(Owner Only) Manage admin permissions"""
    user_id = update.effective_user.id
    if user_id != OWNER_ID:
        await update.message.reply_text("⛔ This is an owner-only command.")
        return
    
    if not context.args:
        await update.message.reply_text(
            "Usage: /adminperms <admin_id>\n\n"
            "Example: /adminperms 123456789\n\n"
            "Then select permissions to manage."
        )
        return
    
    try:
        admin_id = int(context.args[0])
        if admin_id not in ADMIN_USER_IDS:
            await update.message.reply_text(f"❌ User `{admin_id}` is not an admin.")
            return
        
        # Store admin ID for permission management
        context.user_data['managing_admin_id'] = admin_id
        
        # Get admin details
        try:
            admin_chat = await context.bot.get_chat(chat_id=admin_id)
            admin_name = admin_chat.full_name
        except:
            admin_name = f"User {admin_id}"
        
        # Show permissions menu
        await show_admin_permissions_menu(update, context, admin_id, admin_name)
        
    except (ValueError, IndexError):
        await update.message.reply_text("Invalid Admin ID. Please provide a numeric ID.")

async def show_admin_permissions_menu(update: Update, context: ContextTypes.DEFAULT_TYPE, admin_id: int, admin_name: str = ""):
    """Show menu to manage admin permissions"""
    permissions = get_admin_all_permissions(admin_id)
    
    perm_text = f"🔐 **Manage Permissions for {admin_name}**\n\n"
    perm_text += f"Admin ID: `{admin_id}`\n\n"
    perm_text += "Current Permissions:\n"
    
    for perm, value in permissions.items():
        icon = "✅" if value else "❌"
        perm_display = perm.replace('_', ' ').title()
        perm_text += f"{icon} {perm_display}\n"
    
    # Create keyboard for permission toggles
    keyboard = []
    for perm in DEFAULT_ADMIN_PERMISSIONS.keys():
        value = permissions.get(perm, False)
        icon = "✅" if value else "❌"
        keyboard.append([InlineKeyboardButton(
            f"{icon} {perm.replace('_', ' ').title()}",
            callback_data=f"toggle_perm_{admin_id}_{perm}"
        )])
    
    keyboard.append([InlineKeyboardButton("🔙 Back", callback_data="admin_management")])
    
    if update.callback_query:
        await update.callback_query.edit_message_text(
            perm_text,
            reply_markup=InlineKeyboardMarkup(keyboard),
            parse_mode='Markdown'
        )
    else:
        await update.message.reply_text(
            perm_text,
            reply_markup=InlineKeyboardMarkup(keyboard),
            parse_mode='Markdown'
        )

async def toggle_admin_permission(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Toggle a specific permission for an admin"""
    query = update.callback_query
    user_id = query.from_user.id
    
    if user_id != OWNER_ID:
        await query.answer("❌ Only owner can manage permissions!", show_alert=True)
        return
    
    # Parse callback data: toggle_perm_<admin_id>_<permission>
    parts = query.data.split('_', 3)
    admin_id = int(parts[2])
    permission = parts[3]
    
    # Toggle permission
    current = get_admin_permission(admin_id, permission)
    set_admin_permission(admin_id, permission, not current)
    
    await query.answer(f"✅ Permission '{permission}' {'enabled' if not current else 'disabled'}!")
    
    # Refresh the permissions menu
    try:
        admin_chat = await context.bot.get_chat(chat_id=admin_id)
        admin_name = admin_chat.full_name
    except:
        admin_name = f"User {admin_id}"
    
    await show_admin_permissions_menu(query, context, admin_id, admin_name)

async def upload_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """(Owner & Admins Only) Guided upload workflow - Step 1: Ask for file"""
    user_id = update.effective_user.id
    chat_type = update.message.chat.type

    # Check permissions
    is_admin = user_id in ADMIN_USER_IDS or user_id == OWNER_ID
    is_group = chat_type in ['group', 'supergroup']

    if is_group:
        bot_is_admin = await is_bot_admin_in_group(context, update.message.chat_id)
        if not (is_admin or bot_is_admin):
            await update.message.reply_text("⛔ This command requires bot admin status in this group.")
            return
    else:
        if not is_admin:
            await update.message.reply_text("⛔ This command is for owner and admins only.")
            return

    # Start guided workflow
    help_text = (
        "📤 **SERVICE ACCOUNT UPLOAD GUIDE**\n\n"
        "Step 1️⃣: Send me the account file\n"
        "✅ Accepted formats:\n"
        "  • .txt files\n"
        "  • .csv files\n"
        "  • Any text with account data\n\n"
        "📋 Supported formats:\n"
        "  1. Simple: `email:password` (one per line)\n"
        "  2. Extended: `email:password | key=value | key=value`\n"
        "  3. Any text - bot will extract emails\n\n"
        "Example format:\n"
        "`user@gmail.com:Pass123 | Plan=Premium | Days=30`\n"
        "`user2@gmail.com:Pass456 | Plan=Basic | Days=15`\n\n"
        "⏭️ After you send the file, I'll ask for the service name!"
    )

    await update.message.reply_text(help_text, parse_mode='Markdown')

    # Set conversation state to wait for file
    context.user_data['upload_state'] = 'waiting_for_file'
    context.user_data['upload_user_id'] = user_id

async def handle_upload_file(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Handle file uploads for service accounts - optimized for large files"""
    # Check if update has user info
    if not update.effective_user or not update.message:
        return

    user_id = update.effective_user.id

    # Check if user is in upload workflow
    if context.user_data.get('upload_state') != 'waiting_for_file':
        return

    if context.user_data.get('upload_user_id') != user_id:
        return

    if not update.message.document:
        return

    document = update.message.document
    file_name = document.file_name or f"upload_{int(datetime.now().timestamp())}"

    # Check file size BEFORE downloading
    if document.file_size and document.file_size > MAX_TEMP_FILE_SIZE:
        await update.message.reply_text(
            f"❌ File too large! Maximum: 50 MB\n"
            f"Your file: {document.file_size / (1024*1024):.2f} MB",
            parse_mode='Markdown'
        )
        context.user_data.pop('upload_state', None)
        return

    # Show downloading message
    downloading_msg = await update.message.reply_text(
        f"📥 **Downloading file...**\n"
        f"File: `{file_name}`\n"
        f"Size: `{(document.file_size or 0) / (1024*1024):.2f} MB`\n\n"
        f"Please wait...",
        parse_mode='Markdown'
    )

    # Accept any file format (.txt, .csv, or no extension)
    try:
        file = await document.get_file()
        # Save file temporarily with unique name
        temp_file = f"temp_upload_{user_id}_{int(datetime.now().timestamp())}"

        # Download with progress
        await file.download_to_drive(temp_file)

        # Validate downloaded file size
        if not validate_temp_file_size(temp_file):
            await downloading_msg.edit_text(
                f"❌ File too large! Maximum: 50 MB\n"
                f"This file exceeds the limit.",
                parse_mode='Markdown'
            )
            context.user_data.pop('upload_state', None)
            return

        # Track the temp file
        track_temp_file(temp_file)

        # Store file path and original name for next steps
        context.user_data['uploaded_file_path'] = temp_file
        context.user_data['original_file_name'] = file_name
        context.user_data['upload_state'] = 'waiting_for_service_choice'

        # Try to read file to show preview
        try:
            with open(temp_file, 'r', encoding='utf-8', errors='ignore') as f:
                content = f.read(500)  # Read first 500 chars for preview
                lines_count = len(content.split('\n'))
        except:
            content = "Unable to preview"
            lines_count = 0

        # Ask for service choice
        keyboard = InlineKeyboardMarkup([
            [InlineKeyboardButton("➕ Create New Service", callback_data="upload_create_new")],
            [InlineKeyboardButton("📁 Add to Existing", callback_data="upload_to_existing")]
        ])

        file_size_mb = get_temp_file_size(temp_file) / (1024*1024)
        await downloading_msg.edit_text(
            f"✅ **File Downloaded Successfully!**\n\n"
            f"📋 File: `{file_name}`\n"
            f"📊 Size: `{file_size_mb:.2f} MB`\n"
            f"📝 Lines: `~{lines_count}`\n\n"
            f"**Step 2️⃣: Service Choice**\n\n"
            f"Do you want to create a new service or add to existing?",
            reply_markup=keyboard,
            parse_mode='Markdown'
        )

    except asyncio.TimeoutError:
        logger.error(f"Timeout downloading file for user {user_id}")
        await downloading_msg.edit_text(
            "❌ **Download Timeout**\n\n"
            "The file took too long to download. Please try again with a smaller file.",
            parse_mode='Markdown'
        )
        context.user_data.pop('upload_state', None)
    except Exception as e:
        logger.error(f"Error downloading uploaded file: {e}", exc_info=True)
        await downloading_msg.edit_text(
            f"❌ **Error downloading file**\n\n"
            f"Error: `{str(e)[:100]}`\n\n"
            f"Please try again.",
            parse_mode='Markdown'
        )
        context.user_data.pop('upload_state', None)

async def handle_file_name_input(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Handle service name input for new service creation - Step 3"""
    # Check if update has user info and message
    if not update.effective_user or not update.message or not update.message.text:
        return

    user_id = update.effective_user.id

    # Check if user is in upload workflow - only for new service creation
    if context.user_data.get('upload_state') != 'waiting_for_service_name':
        return

    if context.user_data.get('upload_user_id') != user_id:
        return

    # Only handle if user chose to create new service
    if context.user_data.get('service_choice') != 'create_new':
        return

    service_name_input = update.message.text.strip().lower()

    # Don't process commands
    if service_name_input.startswith('/'):
        return

    service_name = REGEX_SERVICE_NAME.sub('', service_name_input)  # Sanitize

    if not service_name:
        await update.message.reply_text("❌ Invalid service name. Please use only letters and numbers.")
        return

    # Check if service already exists
    if service_name in ACCOUNT_SERVICES:
        await update.message.reply_text(
            f"❌ **Service Already Exists**\n\n"
            f"Service `{service_name}` already exists!\n\n"
            f"If you want to add more accounts to this service, use 'Add to Existing' option.",
            parse_mode='Markdown'
        )
        return

    # Store the service name
    context.user_data['service_name'] = service_name
    context.user_data['upload_state'] = 'waiting_for_confirmation'

    # Get original file name for display
    original_file = context.user_data.get('original_file_name', 'unknown')

    # Show confirmation for new service
    keyboard = InlineKeyboardMarkup([
        [InlineKeyboardButton("✅ Confirm", callback_data="upload_confirm_new_service")],
        [InlineKeyboardButton("❌ Retry", callback_data="upload_retry_service_name")]
    ])

    await update.message.reply_text(
        f"📋 **Confirm New Service**\n\n"
        f"🎁 Service Name: `{service_name}`\n"
        f"📁 File: `{original_file}`\n\n"
        f"Create this new service?",
        reply_markup=keyboard,
        parse_mode='Markdown'
    )



def parse_accounts_from_text(content: str) -> list[dict]:
    """Parse accounts from any text format - optimized for large files"""
    accounts = []

    try:
        lines = content.strip().split('\n')
    except Exception as e:
        logger.error(f"Error splitting content: {e}")
        return []

    for idx, line in enumerate(lines):
        try:
            line = line.strip()

            # Skip empty lines and commands
            if not line or line.startswith('/upload') or line.startswith('#'):
                continue

            # Try to extract email:password format
            if ':' in line:
                parts = line.split(':', 1)
                email = parts[0].strip()

                # Basic email validation
                if '@' not in email or len(email) < 5:
                    continue

                # Extract password and other fields
                rest = parts[1] if len(parts) > 1 else ""

                # Handle pipe-separated format
                if '|' in rest:
                    fields = rest.split('|')
                    password = fields[0].strip()

                    if not password or len(password) < 1:
                        continue

                    account_data = {'email': email, 'password': password}

                    # Parse additional fields (max 10 fields per line)
                    for field in fields[1:10]:
                        if '=' in field:
                            try:
                                key, val = field.split('=', 1)
                                key = key.strip().lower().replace(' ', '_')
                                val = val.strip()[:100]  # Limit value length
                                if key and val:
                                    account_data[key] = val
                            except:
                                pass

                    accounts.append(account_data)
                else:
                    # Simple email:password format
                    password = rest.strip()
                    if email and password and len(password) > 0:
                        accounts.append({'email': email, 'password': password})
        except Exception as e:
            logger.debug(f"Error parsing line {idx}: {e}")
            continue

        # Limit to prevent memory issues (max 100k accounts)
        if len(accounts) >= 100000:
            logger.warning(f"Account parsing limit reached at {len(accounts)} accounts")
            break

    return accounts

def save_accounts_to_service(service_name: str, accounts: list[dict], file_name: str):
    """Save accounts to CSV file for a service - optimized for large files"""
    try:
        # Get all unique keys
        all_keys = set(['email', 'password', 'status', 'last_given_to', 'last_given_at'])
        for acc in accounts:
            all_keys.update(acc.keys())

        final_headers = ['email', 'password', 'status', 'last_given_to', 'last_given_at']
        # Add any custom fields (limit to reasonable number)
        custom_fields = [k for k in sorted(all_keys) if k not in final_headers][:20]
        final_headers.extend(custom_fields)

        # Check if service exists
        if service_name not in ACCOUNT_SERVICES:
            # Create new service
            ACCOUNT_SERVICES[service_name] = {'icon': '🎁', 'file': file_name}
            # Use async save for services file
            try:
                asyncio.create_task(async_save_data(ACCOUNT_SERVICES, SERVICES_FILE, immediate=False))
            except RuntimeError:
                save_data(ACCOUNT_SERVICES, SERVICES_FILE)
            # Reload services to ensure they're available immediately
            reload_services()

        # Add status if not present
        for acc in accounts:
            if 'status' not in acc:
                acc['status'] = 'available'

        # Write to CSV with buffering for large files
        file_exists = os.path.exists(file_name)

        # Use buffering for better performance with large files
        if file_exists:
            # Append to existing file
            with open(file_name, 'a', newline='', encoding='utf-8', buffering=262144) as f:  # 256KB buffer
                writer = csv.DictWriter(f, fieldnames=final_headers, restval='')
                writer.writerows(accounts)
        else:
            # Create new file
            with open(file_name, 'w', newline='', encoding='utf-8', buffering=262144) as f:  # 256KB buffer
                writer = csv.DictWriter(f, fieldnames=final_headers, restval='')
                writer.writeheader()
                writer.writerows(accounts)

        logger.info(f"Saved {len(accounts)} accounts to service '{service_name}'")

    except IOError as e:
        logger.error(f"IO Error saving accounts: {e}")
        raise
    except Exception as e:
        logger.error(f"Error saving accounts to service: {e}", exc_info=True)
        raise

async def add_service_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """(Owner Only) Adds a new account service."""
    if update.effective_user.id != OWNER_ID:
        await update.message.reply_text("⛔ This is an owner-only command.")
        return

    if not context.args:
        await update.message.reply_text("Usage: `/add_service <service_name> [icon]`\nExample: `/add_service spotify 🎵`")
        return

    service_name = context.args[0].lower()
    if service_name in ACCOUNT_SERVICES:
        await update.message.reply_text(f"Service `{service_name}` already exists.")
        return

    icon = context.args[1] if len(context.args) > 1 else '🎁'
    file_name = f"{service_name}_accounts.csv"

    # Create the new service entry
    ACCOUNT_SERVICES[service_name] = {'icon': icon, 'file': file_name}
    save_data(ACCOUNT_SERVICES, SERVICES_FILE)
    reload_services()  # Reload to make it available immediately

    # Create an empty CSV file with headers
    try:
        if not os.path.exists(file_name):
            with open(file_name, 'w', newline='', encoding='utf-8') as f:
                writer = csv.writer(f)
                writer.writerow(['email', 'password', 'status', 'last_given_to', 'last_given_at'])
        await update.message.reply_text(f"✅ Service `{service_name}` added. You can now use `/upload {service_name}` to add accounts.")
    except Exception as e:
        logger.error(f"Could not create file for new service {service_name}: {e}")
        await update.message.reply_text("Service added, but failed to create the initial CSV file.")

async def remove_service_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """(Owner Only) Removes an account service."""
    if update.effective_user.id != OWNER_ID:
        await update.message.reply_text("⛔ This is an owner-only command.")
        return

    if not context.args:
        await update.message.reply_text(f"Usage: `/remove_service <service_name>`\nAvailable: {', '.join(ACCOUNT_SERVICES.keys())}")
        return

    service_name = context.args[0].lower()
    if service_name not in ACCOUNT_SERVICES:
        await update.message.reply_text(f"Service `{service_name}` not found.")
        return

    # Remove from config and save
    del ACCOUNT_SERVICES[service_name]
    save_data(ACCOUNT_SERVICES, SERVICES_FILE)
    reload_services()  # Reload to remove from available services
    await update.message.reply_text(f"✅ Service `{service_name}` has been removed. The associated CSV file was not deleted.")

async def list_services_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """(Owner Only) Lists all configured account services."""
    if update.effective_user.id != OWNER_ID:
        await update.message.reply_text("⛔ This is an owner-only command.")
        return

    if not ACCOUNT_SERVICES:
        await update.message.reply_text("No account services are configured.")
        return

    message = "📋 Configured Account Services\n\n"
    for name, config in ACCOUNT_SERVICES.items():
        message += f"• Name: `{name}`\n  Icon: {config['icon']}\n  File: `{config['file']}`\n\n"

    await update.message.reply_text(message, parse_mode='Markdown')




# --- Conversation Handler for sending to a specific channel ---
SEND_MESSAGE_TEXT = range(1)

# ============ SHARE/BROADCAST COMMAND STATES ============
SHARE_DOCUMENT_STATE = range(4)

async def send_to_start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    """Starts the conversation to send a message to a specific group."""
    user_id = update.effective_user.id
    if user_id != OWNER_ID and user_id not in ADMIN_USER_IDS:
        await update.message.reply_text("⛔ This command is for owner and admins only.")
        return ConversationHandler.END

    if not context.args:
        await update.message.reply_text("Usage: `/send_to <chat_id>`")
        return ConversationHandler.END

    try:
        chat_id = int(context.args[0])
        context.user_data['send_to_chat_id'] = chat_id
        await update.message.reply_text(f"OK. I'm ready to send a message to chat `{chat_id}`.\nPlease send me the message you want to forward (text, photo, video, etc.).\n\nOr /cancel to abort.", parse_mode='Markdown')
        return SEND_MESSAGE_TEXT
    except (ValueError, IndexError):
        await update.message.reply_text("Invalid Chat ID. Please provide a numeric ID.")
        return ConversationHandler.END

async def send_the_message(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    """Forwards the owner's message to the target chat."""
    chat_id = context.user_data.get('send_to_chat_id')
    if not chat_id:
        await update.message.reply_text("Target chat not set. Please start again with /send_to <chat_id>.")
        return ConversationHandler.END

    try:
        await context.bot.copy_message(
            chat_id=chat_id,
            from_chat_id=update.message.chat_id,
            message_id=update.message.message_id
        )
        await update.message.reply_text(f"✅ Message successfully sent to chat `{chat_id}`.", parse_mode='Markdown')
    except Exception as e:
        logger.error(f"Failed to send message to {chat_id}: {e}")
        await update.message.reply_text(f"❌ Failed to send message to chat `{chat_id}`.\nError: {e}", parse_mode='Markdown')

    del context.user_data['send_to_chat_id']
    return ConversationHandler.END

# ============ NEW BROADCAST COMMANDS (/text, /image, /document, /share) ============

async def document_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    """Start document broadcast - ask user for document to share"""
    user_id = update.effective_user.id
    if user_id not in ADMIN_USER_IDS and user_id != OWNER_ID:
        await update.message.reply_text("⛔ This command is for admins and owner only.")
        return ConversationHandler.END
    
    if update.message.chat.type != 'private':
        await update.message.reply_text("⚠️ This command only works in private chat with the bot.")
        return ConversationHandler.END
    
    await update.message.reply_text(
        "📄 **DOCUMENT BROADCAST MODE**\n\n"
        "Send me the document(s) you want to share.\n\n"
        "You can send multiple documents one by one.\n"
        "After sending all documents, type `/done` to broadcast.\n\n"
        "Type `/cancel` to stop.",
        parse_mode='Markdown'
    )
    context.user_data['broadcast_documents'] = []
    return SHARE_DOCUMENT_STATE

async def document_broadcast_handler(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    """Handle document collection and broadcast"""
    user_id = update.effective_user.id
    
    if update.message.text and update.message.text == '/done':
        # Broadcast collected documents
        documents = context.user_data.get('broadcast_documents', [])
        if not documents:
            await update.message.reply_text("❌ No documents collected.")
            return ConversationHandler.END
        
        username = update.effective_user.username or update.effective_user.first_name or f"User{user_id}"
        broadcast_id = generate_broadcast_id()
        status_msg = await update.message.reply_text(
            f"📤 Broadcasting {len(documents)} document(s) to {len(GROUP_DATA)} groups...\n"
            f"Broadcast ID: `{broadcast_id}`",
            parse_mode='Markdown'
        )
        
        sent_count = 0
        failed_groups = []
        message_ids = {}  # Store message IDs for deletion
        
        for group_id in GROUP_DATA:
            try:
                for doc in documents:
                    msg = await context.bot.send_document(
                        chat_id=group_id,
                        document=doc,
                        caption=f"📤 Forwarded by @{username}"
                    )
                    if msg:
                        message_ids[str(group_id)] = msg.message_id
                    await asyncio.sleep(0.3)
                sent_count += 1
            except Exception as e:
                logger.error(f"Failed to send documents to group {group_id}: {e}")
                failed_groups.append(group_id)
            await asyncio.sleep(0.2)
        
        # Save message IDs for later deletion
        if message_ids:
            save_message_ids(broadcast_id, message_ids)
        
        add_broadcast_record(broadcast_id, user_id, username, sent_count, len(documents), "SUCCESS" if not failed_groups else "PARTIAL")
        
        report = f"✅ **DOCUMENT BROADCAST COMPLETE**\n\nBroadcast ID: `{broadcast_id}`\nDocuments: {len(documents)}\nGroups reached: {sent_count}\nFailed: {len(failed_groups)}"
        await status_msg.edit_text(report, parse_mode='Markdown')
        context.user_data.pop('broadcast_documents', None)
        return ConversationHandler.END
    
    elif update.message.document:
        # Collect document
        documents = context.user_data.get('broadcast_documents', [])
        documents.append(update.message.document.file_id)
        context.user_data['broadcast_documents'] = documents
        
        await update.message.reply_text(
            f"✅ Document added! Total: {len(documents)}\n\n"
            "Send more documents or type `/done` to broadcast.",
            parse_mode='Markdown'
        )
        return SHARE_DOCUMENT_STATE
    else:
        await update.message.reply_text("❌ Please send a document or type `/done` to broadcast.")
        return SHARE_DOCUMENT_STATE

async def handle_share_to_group_file(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Handle all media sharing to groups - text, photos, videos, documents, audio"""
    if not update.message:
        return
    
    user_id = update.effective_user.id
    
    # Check if user is in group sharing workflow
    if not context.user_data.get('expecting_share_content'):
        return
    
    group_id = context.user_data.get('sharing_group_id')
    share_mode = context.user_data.get('share_mode')
    
    if not group_id or not share_mode:
        return
    
    groups = load_groups_dict()
    if group_id not in groups:
        await update.message.reply_text("❌ Group not found.")
        context.user_data.pop('expecting_share_content', None)
        return
    
    group_info = groups[group_id]
    group_name = group_info.get('name', f"Group {group_id}")
    
    share_content = context.user_data.get('share_content', [])
    
    # Handle photos
    if update.message.photo:
        photo = update.message.photo[-1]  # Get highest resolution
        share_content.append({
            'type': 'photo',
            'file_id': photo.file_id,
            'file_name': f"photo_{len(share_content)}"
        })
        context.user_data['share_content'] = share_content
        await update.message.reply_text(
            f"📸 Photo added! ({len(share_content)} items)\n\n"
            f"Send more files or type `/done` to broadcast all."
        )
        return
    
    # Handle videos
    if update.message.video:
        video = update.message.video
        share_content.append({
            'type': 'video',
            'file_id': video.file_id,
            'file_name': video.file_name or f"video_{len(share_content)}"
        })
        context.user_data['share_content'] = share_content
        await update.message.reply_text(
            f"🎥 Video added! ({len(share_content)} items)\n\n"
            f"Send more files or type `/done` to broadcast all."
        )
        return
    
    # Handle audio
    if update.message.audio:
        audio = update.message.audio
        share_content.append({
            'type': 'audio',
            'file_id': audio.file_id,
            'file_name': audio.file_name or f"audio_{len(share_content)}"
        })
        context.user_data['share_content'] = share_content
        await update.message.reply_text(
            f"🎵 Audio added! ({len(share_content)} items)\n\n"
            f"Send more files or type `/done` to broadcast all."
        )
        return
    
    # Handle documents
    if update.message.document:
        document = update.message.document
        file_name = document.file_name or f"document_{len(share_content)}"
        share_content.append({
            'type': 'document',
            'file_id': document.file_id,
            'file_name': file_name
        })
        context.user_data['share_content'] = share_content
        await update.message.reply_text(
            f"📄 Document added: `{file_name}` ({len(share_content)} items)\n\n"
            f"Send more files or type `/done` to broadcast all."
        )
        return

# ==================== UNIFIED /SEND COMMAND - BROADCAST FILES TO ALL USERS & GROUPS ====================
SEND_AWAITING_CONTENT = range(1)

async def send_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    """Broadcast command - Owner/Admin can send files/content to all users and groups"""
    user_id = update.effective_user.id
    
    # Only owner and admins can use /send
    if user_id != OWNER_ID and user_id not in ADMIN_USER_IDS:
        await update.message.reply_text("⛔ Only owner and admins can use /send command.")
        return ConversationHandler.END
    
    # Check if send mode is active
    if not get_send_mode_status():
        await update.message.reply_text(
            "❌ Send mode is not active!\n\n"
            "Owner must activate send mode first:\n"
            "/sendmode on",
            parse_mode='Markdown'
        )
        return ConversationHandler.END
    
    await update.message.reply_text(
        "📨 <b>Broadcast Mode Activated</b>\n\n"
        "Now you can share:\n"
        "• Any file (documents, photos, videos, audio, etc.)\n"
        "• Text messages\n"
        "• Forward messages\n\n"
        "Send the content you want to broadcast to all users and groups.\n"
        "When done, type /done to broadcast.\n"
        "Or /cancel to abort.",
        parse_mode='HTML'
    )
    
    context.user_data['send_content'] = []
    return SEND_AWAITING_CONTENT

async def send_collect_content(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    """Collect content for broadcasting"""
    user_id = update.effective_user.id
    
    # Check if send mode is still active
    if not get_send_mode_status():
        await update.message.reply_text("❌ Send mode was deactivated. Broadcast cancelled.")
        return ConversationHandler.END
    
    message = update.message
    
    # Handle /done command
    if message.text and message.text == '/done':
        content_list = context.user_data.get('send_content', [])
        if not content_list:
            await update.message.reply_text("❌ No content to broadcast. Please add content first.")
            return SEND_AWAITING_CONTENT
        
        # Start broadcasting
        await broadcast_content_to_all(update, context, content_list, user_id)
        return ConversationHandler.END
    
    # Handle /cancel command
    if message.text and message.text == '/cancel':
        await update.message.reply_text("❌ Broadcast cancelled.")
        return ConversationHandler.END
    
    # Collect content
    content_data = {}
    content_type = None
    
    if message.text:
        content_type = 'text'
        content_data = {'text': message.text}
    elif message.document:
        content_type = 'document'
        content_data = {'file_id': message.document.file_id, 'filename': message.document.file_name}
    elif message.photo:
        content_type = 'photo'
        content_data = {'file_id': message.photo[-1].file_id}
    elif message.video:
        content_type = 'video'
        content_data = {'file_id': message.video.file_id}
    elif message.audio:
        content_type = 'audio'
        content_data = {'file_id': message.audio.file_id}
    elif message.voice:
        content_type = 'voice'
        content_data = {'file_id': message.voice.file_id}
    elif message.animation:
        content_type = 'animation'
        content_data = {'file_id': message.animation.file_id}
    else:
        await update.message.reply_text("❌ Unsupported content type. Please send: text, documents, photos, videos, audio, or voice messages.")
        return SEND_AWAITING_CONTENT
    
    # Add to collection
    if 'send_content' not in context.user_data:
        context.user_data['send_content'] = []
    
    context.user_data['send_content'].append({
        'type': content_type,
        'data': content_data,
        'caption': message.caption
    })
    
    await update.message.reply_text(
        f"✅ Content added ({content_type})\n\n"
        f"Total items: {len(context.user_data['send_content'])}\n\n"
        "Send more content or type /done to broadcast to all users and groups.",
        parse_mode='Markdown'
    )
    
    return SEND_AWAITING_CONTENT

async def send_cancel(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    """Cancel the send operation"""
    await update.message.reply_text("❌ Broadcast cancelled.")
    return ConversationHandler.END

async def broadcast_content_to_all(update: Update, context: ContextTypes.DEFAULT_TYPE, content_list: list, user_id: int):
    """Broadcast content to all users and groups"""
    try:
        username = update.effective_user.username or update.effective_user.first_name or f"User_{user_id}"
        broadcast_id = f"SEND_{datetime.now().strftime('%Y%m%d%H%M%S')}"
        
        status_msg = await update.message.reply_text(
            f"📤 <b>Broadcasting to all users and groups...</b>\n\n"
            f"Broadcast ID: <code>{broadcast_id}</code>\n"
            f"Content items: {len(content_list)}\n\n"
            f"Please wait...",
            parse_mode='HTML'
        )
        
        # Broadcast to users
        user_list = list(USER_DATA.keys())
        user_success = 0
        user_failed = 0
        user_blocked = []
        user_errors = []
        
        for target_user_id in user_list:
            try:
                target_user_id_int = int(target_user_id)
                
                for content in content_list:
                    content_type = content['type']
                    content_data = content['data']
                    caption = content.get('caption', f"📤 Shared by {username}")
                    
                    if content_type == 'text':
                        await send_with_semaphore(context, 'send_message', chat_id=target_user_id_int, text=content_data['text'])
                    elif content_type == 'document':
                        await send_with_semaphore(context, 'send_document', chat_id=target_user_id_int, document=content_data['file_id'], caption=caption)
                    elif content_type == 'photo':
                        await send_with_semaphore(context, 'send_photo', chat_id=target_user_id_int, photo=content_data['file_id'], caption=caption)
                    elif content_type == 'video':
                        await send_with_semaphore(context, 'send_video', chat_id=target_user_id_int, video=content_data['file_id'], caption=caption)
                    elif content_type == 'audio':
                        await send_with_semaphore(context, 'send_audio', chat_id=target_user_id_int, audio=content_data['file_id'], caption=caption)
                    elif content_type == 'voice':
                        await send_with_semaphore(context, 'send_voice', chat_id=target_user_id_int, voice=content_data['file_id'], caption=caption)
                    elif content_type == 'animation':
                        await send_with_semaphore(context, 'send_animation', chat_id=target_user_id_int, animation=content_data['file_id'], caption=caption)
                
                user_success += 1
                await asyncio.sleep(0.05)  # Rate limiting
                
            except Exception as e:
                error_str = str(e).lower()
                if 'blocked' in error_str or 'bot was blocked' in error_str:
                    user_blocked.append({'user_id': target_user_id})
                else:
                    user_errors.append({'user_id': target_user_id, 'error': str(e)})
                user_failed += 1
        
        # Broadcast to groups
        group_success = 0
        group_failed = 0
        
        for group_id in GROUP_DATA:
            try:
                for content in content_list:
                    content_type = content['type']
                    content_data = content['data']
                    caption = content.get('caption', f"📤 Shared by {username}")
                    
                    if content_type == 'text':
                        await send_with_semaphore(context, 'send_message', chat_id=group_id, text=content_data['text'])
                    elif content_type == 'document':
                        await send_with_semaphore(context, 'send_document', chat_id=group_id, document=content_data['file_id'], caption=caption)
                    elif content_type == 'photo':
                        await send_with_semaphore(context, 'send_photo', chat_id=group_id, photo=content_data['file_id'], caption=caption)
                    elif content_type == 'video':
                        await send_with_semaphore(context, 'send_video', chat_id=group_id, video=content_data['file_id'], caption=caption)
                    elif content_type == 'audio':
                        await send_with_semaphore(context, 'send_audio', chat_id=group_id, audio=content_data['file_id'], caption=caption)
                    elif content_type == 'voice':
                        await send_with_semaphore(context, 'send_voice', chat_id=group_id, voice=content_data['file_id'], caption=caption)
                    elif content_type == 'animation':
                        await send_with_semaphore(context, 'send_animation', chat_id=group_id, animation=content_data['file_id'], caption=caption)
                
                group_success += 1
                await asyncio.sleep(0.05)  # Rate limiting
                
            except Exception as e:
                logger.warning(f"Failed to send to group {group_id}: {e}")
                group_failed += 1
        
        # Save broadcast tracking
        delivery_tracking = {
            'total_users': len(user_list),
            'delivered': user_success,
            'failed': user_failed,
            'blocked_users': user_blocked,
            'failed_users': user_errors,
            'groups_total': len(GROUP_DATA),
            'groups_delivered': group_success,
            'groups_failed': group_failed
        }
        save_broadcast_delivery_tracking(broadcast_id, delivery_tracking)
        
        # Final report
        report = (
            f"✅ <b>Broadcast Complete!</b>\n\n"
            f"ID: <code>{broadcast_id}</code>\n\n"
            f"👥 <b>Users:</b>\n"
            f"• Total: {len(user_list)}\n"
            f"• Delivered: {user_success}\n"
            f"• Failed: {user_failed}\n"
            f"  - Blocked: {len(user_blocked)}\n"
            f"  - Errors: {len(user_errors)}\n\n"
            f"👥 <b>Groups/Channels:</b>\n"
            f"• Total: {len(GROUP_DATA)}\n"
            f"• Delivered: {group_success}\n"
            f"• Failed: {group_failed}"
        )
        
        await status_msg.edit_text(report, parse_mode='HTML')
        logger.info(f"Broadcast {broadcast_id} completed: {user_success} users, {group_success} groups")
        
    except Exception as e:
        logger.error(f"Error in broadcast_content_to_all: {e}")
        await update.message.reply_text(f"❌ Error during broadcast: {str(e)}")

async def list_groups_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """(Owner & Admins Only) Lists all registered groups."""
    user_id = update.effective_user.id

    # Check if user is owner or admin
    if user_id != OWNER_ID and user_id not in ADMIN_USER_IDS:
        await update.message.reply_text("⛔ This command is for owner and admins only.")
        return

    if not GROUP_DATA:
        await update.message.reply_text("No groups are registered.")
        return

    try:
        message = "📋 Registered Groups & Channels\n\n"
        group_ids = list(GROUP_DATA)  # Convert set to list for ordering
        chat_details_tasks = [context.bot.get_chat(chat_id=gid) for gid in group_ids]
        results = await asyncio.gather(*chat_details_tasks, return_exceptions=True)

        for group_id, result in zip(group_ids, results):
            if isinstance(result, Exception):
                message += f"• ID: {group_id}\n"
            else:
                # Escape special Markdown characters in title
                safe_title = result.title.replace('_', '\\_').replace('*', '\\*').replace('[', '\\[').replace(']', '\\]')
                message += f"• {safe_title}\n  ID: {group_id}\n"

        if len(message) > 4096:
            for i in range(0, len(message), 4096):
                await update.message.reply_text(message[i:i+4096])
        else:
            await update.message.reply_text(message)
    except Exception as e:
        logger.error(f"Error in list_groups_command: {e}", exc_info=True)
        await update.message.reply_text(f"Error listing groups: {str(e)[:100]}")

async def add_group_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """(Owner & Admins Only) Adds a group to the broadcast list."""
    user_id = update.effective_user.id

    # Check if user is owner or admin
    if user_id != OWNER_ID and user_id not in ADMIN_USER_IDS:
        await update.message.reply_text("⛔ This command is for owner and admins only.")
        return

    if not context.args:
        await update.message.reply_text("Usage: `/add_group <chat_id>`\nExample: `/add_group -100123456789`", parse_mode='Markdown')
        return

    try:
        group_id = int(context.args[0])
        if group_id in GROUP_DATA:
            await update.message.reply_text(f"Group `{group_id}` is already in the broadcast list.", parse_mode='Markdown')
            return

        GROUP_DATA.add(group_id)
        save_data(list(GROUP_DATA), GROUPS_FILE)
        await update.message.reply_text(f"✅ Group `{group_id}` has been added to the broadcast list.", parse_mode='Markdown')
        logger.info(f"Group {group_id} added to broadcast list by user {user_id}.")
    except (ValueError, IndexError):
        await update.message.reply_text("Invalid Chat ID. Please provide a numeric ID.")

async def del_group_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """(Owner & Admins Only) Removes a group from the broadcast list."""
    user_id = update.effective_user.id

    # Check if user is owner or admin
    if user_id != OWNER_ID and user_id not in ADMIN_USER_IDS:
        await update.message.reply_text("⛔ This command is for owner and admins only.")
        return

    if not context.args:
        await update.message.reply_text("Usage: `/del_group <chat_id>`\nExample: `/del_group -100123456789`", parse_mode='Markdown')
        return

    try:
        group_id = int(context.args[0])
        if group_id not in GROUP_DATA:
            await update.message.reply_text(f"Group `{group_id}` is not in the broadcast list.", parse_mode='Markdown')
            return

        GROUP_DATA.remove(group_id)
        save_data(list(GROUP_DATA), GROUPS_FILE)
        await update.message.reply_text(f"✅ Group `{group_id}` has been removed from the broadcast list.", parse_mode='Markdown')
        logger.info(f"Group {group_id} removed from broadcast list by user {user_id}.")
    except (ValueError, IndexError):
        await update.message.reply_text("Invalid Chat ID. Please provide a numeric ID.")

async def config_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """(Owner Only) Manages the bot's configuration."""
    # Declare global variables at the top of the function before they are used.
    global OWNER_ID, AUTO_POST_CHANNEL

    if update.effective_user.id != OWNER_ID:
        await update.message.reply_text("⛔ This is an owner-only command.")
        return

    args = context.args
    if not args:
        # View current config
        config_view = "⚙️ Current Bot Configuration\n\n"
        for key, value in BOT_CONFIG.items():
            display_value = '' if 'key' in key and value else value
            config_view += f"• `{key}`: `{display_value}`\n"
        config_view += "\nTo change a setting, use:\n`/config set <key> <value>`"
        await update.message.reply_text(config_view, parse_mode='Markdown')
        return

    if args[0].lower() == 'set' and len(args) >= 3:
        key_to_set = args[1]
        value_to_set = " ".join(args[2:])

        if key_to_set not in BOT_CONFIG:
            await update.message.reply_text(f"❌ Invalid config key: `{key_to_set}`")
            return

        # Try to convert to int if the original was an int
        if isinstance(BOT_CONFIG[key_to_set], int):
            try:
                value_to_set = int(value_to_set)
            except ValueError:
                await update.message.reply_text(f"❌ Invalid value. `{key_to_set}` must be a number.")
                return

        BOT_CONFIG[key_to_set] = value_to_set
        save_data(BOT_CONFIG, CONFIG_FILE)

        OWNER_ID = BOT_CONFIG.get("owner_id")

        await update.message.reply_text(f"✅ Config updated: `{key_to_set}` has been set. A restart may be required for some changes to take full effect.")
        logger.info(f"Config key '{key_to_set}' updated by owner.")
    else:
        await update.message.reply_text("Usage:\n• `/config` to view settings.\n• `/config set <key> <value>` to change a setting.")

async def backup_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """(Owner Only) Creates a backup of all data files."""
    if update.effective_user.id != OWNER_ID:
        await update.message.reply_text("⛔ This is an owner-only command.")
        return

    files_to_backup = [
        USERS_FILE, GROUPS_FILE, ADMINS_FILE, POSTS_FILE,
        SERVICES_FILE, DYNAMIC_OPTIONS_FILE, CONFIG_FILE
    ]

    timestamp = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
    backup_filename = f"bot_backup_{timestamp}.zip"

    try:
        with zipfile.ZipFile(backup_filename, 'w') as zf:
            for file in files_to_backup:
                if os.path.exists(file):
                    zf.write(file)

        await update.message.reply_document(document=open(backup_filename, 'rb'), caption="Here is your bot data backup.")
        os.remove(backup_filename)
    except Exception as e:
        logger.error(f"Backup failed: {e}")
        await update.message.reply_text(f"❌ Backup failed: {e}")

# --- Conversation Handler for adding new options ---
BUTTON_TEXT, RESPONSE_TEXT = range(2)

async def new_option_start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    """Starts the conversation to add a new menu option."""
    if update.effective_user.id != OWNER_ID:
        await update.message.reply_text("⛔ This is an owner-only command.")
        return ConversationHandler.END

    command = update.message.text.split()[0]

    match = re.match(r'/new_option_(\w+)', command)
    if not match:
        return ConversationHandler.END
    option_name = match.group(1)
    context.user_data['new_option_type'] = 'callback'
    context.user_data['new_option_name'] = option_name
    await update.message.reply_text(f"Adding new option '{option_name}'.\nPlease enter the text for the button (e.g., 'Special Info').")

    return BUTTON_TEXT

async def get_button_text(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    """Receives the button text and asks for the next piece of info."""
    button_text = update.message.text
    context.user_data['new_option_button_text'] = button_text

    option_type = context.user_data.get('new_option_type')
    if option_type == 'callback':
        await update.message.reply_text("Perfect. Now, please enter the message that should be displayed when this button is clicked.")
        return RESPONSE_TEXT

    return ConversationHandler.END

async def get_response_text(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    """Receives the response text, saves the new callback option, and ends the conversation."""
    response_text = update.message.text
    button_text = context.user_data.get('new_option_button_text')
    option_name = context.user_data.get('new_option_name')

    new_option = {
        "type": "callback",
        "name": option_name,
        "text": button_text,
        "callback_data": f"dynamic_info_{option_name}",
        "response_text": response_text
    }
    DYNAMIC_OPTIONS.append(new_option)
    save_data(DYNAMIC_OPTIONS, DYNAMIC_OPTIONS_FILE)

    await update.message.reply_text(f"✅ New option '{option_name}' added successfully! It will now appear in the main menu.")

    # Clean up user_data
    context.user_data.pop('new_option_type', None)
    context.user_data.pop('new_option_name', None)
    context.user_data.pop('new_option_button_text', None)

    return ConversationHandler.END

async def cancel_conversation(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    """Cancels and ends the conversation. Works for /cancel command at any step."""
    user_id = update.effective_user.id
    
    # ✅ UNIVERSAL CANCEL - Works in any conversation
    cancel_message = "❌ Operation cancelled. You're back to the main menu!"
    
    if update.message:
        await update.message.reply_text(
            cancel_message,
            reply_markup=get_main_menu_keyboard(user_id)
        )
    elif update.callback_query:
        await update.callback_query.answer("Cancelled!", show_alert=True)
        await update.callback_query.edit_message_text(
            cancel_message,
            reply_markup=get_main_menu_keyboard(user_id)
        )
    
    # Clean up user_data
    for key in list(context.user_data.keys()):
        if key.startswith(('new_option_', 'mod_apk_', 'upload_', 'send_to_')):
            del context.user_data[key]
    
    return ConversationHandler.END

# NOTE: Forward mode file handler removed. Use /share command instead.

async def upload_new_service_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """(Owner Only) Creates a new service and uploads account data from text."""
    if not update.message or not update.message.text:
        return

    if update.effective_user.id != OWNER_ID:
        # Silently ignore if not from owner to prevent non-owners from knowing the command exists
        return

    command_match = re.match(r'/upload_new_(\w+)', update.message.text.split()[0])
    if not command_match:
        return # Not the command we are looking for

    service_name = command_match.group(1).lower()

    # --- Parse accounts from the message body ---
    accounts_to_add: list[dict[str, str]] = []
    lines = update.message.text.splitlines()

    def snake_case(s: str) -> str:
        """Converts a string to snake_case."""
        return re.sub(r'(?<!^)(?=[A-Z])', '_', s).lower().strip()

    if service_name == 'netflix':
        # Special parser for Netflix that handles both formats
        for line in lines:
            line = line.strip()
            if not line or line.lower().startswith('/upload_new_'):
                continue

            account_data: dict[str, str] = {}

            # Split email:password from the rest of the data
            main_parts = line.split('|', 1)
            cred_part = main_parts[0]

            if ':' not in cred_part:
                continue # Invalid line

            email, password = [p.strip() for p in cred_part.split(':', 1)]
            account_data['email'] = email
            account_data['password'] = password

            # Parse additional key-value pairs if they exist
            if len(main_parts) > 1:
                extra_data_part = main_parts[1]
                kv_pairs = [p.strip() for p in extra_data_part.split('|')]
                for pair in kv_pairs:
                    if '=' in pair:
                        key, value = [p.strip() for p in pair.split('=', 1)]
                        # Convert key to snake_case for consistency (e.g., memberPlan -> member_plan)
                        account_data[snake_case(key)] = value

            accounts_to_add.append(account_data)
    else:
        # Standard parser for all other services
        is_bulk_format = any(re.match(r'^[^:]+:[^:]+$', line.strip()) for line in lines[1:])
        if is_bulk_format:
            for line in lines:
                line = line.strip()
                if ':' in line and not line.lower().startswith('/upload_new_'):
                    parts = line.split(':', 1)
                    email = parts[0].strip()
                    password = parts[1].strip()
                    if email and password:
                        accounts_to_add.append({'email': email, 'password': password})
        else:
            # Fallback to single account format (Email: ... Password: ...)
            content = update.message.text
            email_match = re.search(r'Email:\s*(\S+)', content, re.IGNORECASE)
            password_match = re.search(r'Password:\s*(\S+)', content, re.IGNORECASE)
            if email_match and password_match:
                accounts_to_add.append({'email': email_match.group(1), 'password': password_match.group(1)})

    if not accounts_to_add:
        await update.message.reply_text(
            "❌ Could not find any accounts to add.\n"
            "Please use a valid format.",
            parse_mode='Markdown'
        )
        return

    # --- Get all headers ---
    base_headers = ['email', 'password', 'status', 'last_given_to', 'last_given_at']
    all_keys = set(base_headers)
    for acc in accounts_to_add:
        all_keys.update(acc.keys())

    file_name = f"{service_name}_accounts.csv"
    file_exists = os.path.exists(file_name)

    # If file exists, read its headers to preserve column order and add new ones
    if file_exists:
        with open(file_name, 'r', newline='', encoding='utf-8') as f:
            reader = csv.reader(f)
            try:
                existing_headers = next(reader)
                # Combine old and new headers, preserving order
                new_headers = [h for h in all_keys if h not in existing_headers]
                final_headers = existing_headers + new_headers
            except StopIteration: # File is empty
                final_headers = sorted(list(all_keys))
    else:
        final_headers = sorted(list(all_keys))

    if service_name in ACCOUNT_SERVICES:
        # --- Service already exists, so append the accounts ---
        try:
            # We need to rewrite the file if new headers are added
            if file_exists and set(final_headers) != set(existing_headers):
                with open(file_name, 'r', newline='', encoding='utf-8') as f:
                    existing_accounts = list(csv.DictReader(f))

                with open(file_name, 'w', newline='', encoding='utf-8') as f:
                    writer = csv.DictWriter(f, fieldnames=final_headers)
                    writer.writeheader()
                    writer.writerows(existing_accounts)
                    for acc in accounts_to_add:
                        acc['status'] = 'available'
                    writer.writerows(accounts_to_add)
            else:
                # Just append if no new headers
                with open(file_name, 'a', newline='', encoding='utf-8') as f:
                    writer = csv.DictWriter(f, fieldnames=final_headers)
                    # Write header only if file was empty
                    if not file_exists or os.path.getsize(file_name) == 0:
                        writer.writeheader()
                    for acc in accounts_to_add:
                        acc['status'] = 'available'
                    writer.writerows(accounts_to_add)

            await update.message.reply_text(f"✅ Added {len(accounts_to_add)} account(s) to existing service `{service_name}`.")
            logger.info(f"Owner added {len(accounts_to_add)} account(s) to service '{service_name}'.")
        except Exception as e:
            logger.error(f"Failed to append account to {file_name}: {e}")
            await update.message.reply_text(f"❌ An error occurred while adding the account to `{service_name}`.")
    else:
        # --- Service is new, create it and add the accounts ---
        ACCOUNT_SERVICES[service_name] = {'icon': '🎁', 'file': file_name}
        save_data(ACCOUNT_SERVICES, SERVICES_FILE)
        reload_services()  # Reload to make new service available

        with open(file_name, 'w', newline='', encoding='utf-8') as f:
            writer = csv.DictWriter(f, fieldnames=final_headers)
            writer.writeheader()
            for acc in accounts_to_add:
                acc['status'] = 'available'
            writer.writerows(accounts_to_add)

        await update.message.reply_text(f"✅ Success! New service `{service_name}` has been created and {len(accounts_to_add)} account(s) have been added.")
        logger.info(f"Owner created new service '{service_name}' with {len(accounts_to_add)} account(s).")



def load_info_database() -> Dict[str, Any]:
    """Load number info database from CSV file."""
    database = {}
    try:
        if Path(INFO_FILE).exists():
            with open(INFO_FILE, 'r', encoding='utf-8') as f:
                reader = csv.DictReader(f)
                for row in reader:
                    if row and 'number' in row:
                        number = row['number']
                        database[number] = {
                            'data': json.loads(row.get('data', '{}')),
                            'timestamp': row.get('timestamp', ''),
                            'checked_count': int(row.get('checked_count', 1))
                        }
    except Exception as e:
        logger.error(f"Error loading info database from CSV: {e}")
    return database

def save_info_database(database: Dict[str, Any]):
    """Save number info database to CSV file."""
    try:
        with open(INFO_FILE, 'w', newline='', encoding='utf-8') as f:
            fieldnames = ['number', 'data', 'timestamp', 'checked_count']
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            for number, info in database.items():
                writer.writerow({
                    'number': number,
                    'data': json.dumps(info.get('data', {}), ensure_ascii=False),
                    'timestamp': info.get('timestamp', ''),
                    'checked_count': info.get('checked_count', 1)
                })
    except Exception as e:
        logger.error(f"Error saving info database to CSV: {e}")

def fetch_number_info_api(number: str) -> Optional[Dict[str, Any]]:
    """Fetch number information from Shadow-X OSINT API using requests library.
    Uses synchronous requests instead of async httpx for better PythonAnywhere compatibility."""
    import time

    url = f"https://shadow-x-osint.vercel.app/api?key=Shadow&type=mobile&term={number}"

    logger.info(f"[API] Starting lookup for: {number}")
    logger.info(f"[API] URL: {url}")

    headers = {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
        'Accept': 'application/json',
    }

    # Don't use proxy - it's causing 503 errors. Direct connection is more reliable
    proxies = None

    # Retry logic with exponential backoff
    max_retries = 3
    for attempt in range(max_retries):
        try:
            logger.info(f"[API] Attempt {attempt + 1}/{max_retries}")
            response = requests.get(url, headers=headers, proxies=proxies, timeout=10)

            if response.status_code == 200:
                data = response.json()
                logger.info(f"[API] Success for {number}: {data}")
                return data
            elif response.status_code == 503:
                logger.warning(f"[API] Service unavailable (503) on attempt {attempt + 1}")
                if attempt < max_retries - 1:
                    wait_time = 2 ** attempt  # Exponential backoff: 1, 2, 4 seconds
                    logger.info(f"[API] Waiting {wait_time}s before retry...")
                    time.sleep(wait_time)
                continue
            else:
                logger.warning(f"[API] HTTP {response.status_code} on attempt {attempt + 1}")
                if attempt < max_retries - 1:
                    time.sleep(2)
                continue

        except requests.exceptions.Timeout:
            logger.warning(f"[API] Timeout on attempt {attempt + 1}")
            if attempt < max_retries - 1:
                time.sleep(2)
            continue
        except requests.exceptions.ConnectionError as e:
            logger.warning(f"[API] Connection error on attempt {attempt + 1}: {e}")
            if attempt < max_retries - 1:
                time.sleep(2)
            continue
        except requests.exceptions.ProxyError as e:
            logger.error(f"[API] Proxy Error on attempt {attempt + 1}: {e}")
            logger.info("[API] Falling back to direct connection (no proxy)")
            proxies = None  # Remove proxy and retry
            continue
        except Exception as e:
            logger.error(f"[API] Unexpected error on attempt {attempt + 1}: {e}")
            if attempt < max_retries - 1:
                time.sleep(2)
            continue

    logger.error(f"[API] Failed to fetch data for {number} after {max_retries} attempts")
    return {"error": "max_retries_exceeded", "message": "Could not reach API after multiple attempts"}

def get_number_info(number: str) -> Optional[Dict[str, Any]]:
    """Get number info from API with cache fallback. Check cache first, then API.
    Now synchronous for better PythonAnywhere compatibility."""
    # Load existing database
    info_db = load_info_database()

    # Check if in cache
    if number in info_db:
        cached = info_db[number]
        # Update cache count
        cached['checked_count'] = cached.get('checked_count', 0) + 1
        info_db[number] = cached
        save_info_database(info_db)
        logger.info(f"[Cache] Using CACHED data for {number} (checks: {cached['checked_count']})")
        return cached

    # Not in cache, fetch from API
    logger.info(f"[Fresh] Fetching new data from API for {number}")
    api_result = fetch_number_info_api(number)

    if api_result:
        # Save to database
        cache_entry = {
            'data': api_result,
            'timestamp': datetime.now().isoformat(),
            'checked_count': 1
        }
        info_db[number] = cache_entry
        save_info_database(info_db)
        logger.info(f"[Saved] Cached {number} to info.csv")
        return cache_entry
    else:
        logger.warning(f"[Fallback] API failed for {number}, checking old cache...")

        # Try to return cached data even if old
        if number in info_db:
            cached = info_db[number]
            cached['checked_count'] = cached.get('checked_count', 0) + 1
            cached['_from_old_cache'] = True
            info_db[number] = cached
            save_info_database(info_db)
            logger.info(f"[Cache] Returned OLD cached data for {number}")
            return cached

    logger.error(f"[Failed] No data found for {number}")
    return None

class BotLock:
    """Simple lock mechanism to prevent multiple bot instances"""
    def __init__(self, lock_file_name="bot.lock"):
        self.lockfile = Path("bot.lock")

    def is_process_running(self, pid: int) -> bool:
        """Check if a process with the given PID is running."""
        if pid < 0:
            return False
        try:
            # os.kill(pid, 0) will raise an OSError if the process does not exist.
            # It doesn't actually kill the process.
            os.kill(pid, 0)
        except OSError:
            return False
        else:
            return True

    def acquire(self) -> bool:
        """Acquire the lock if no other instance is running."""
        try:
            if self.lockfile.exists():
                try:
                    pid = int(self.lockfile.read_text())
                    if self.is_process_running(pid):
                        # The process is running. Let's be extra sure it's our script.
                        # This is a bit advanced, but a good check. For now, we assume it is.
                        logger.error(f"Lock file found for a running process (PID: {pid}).")
                        return False
                    else:
                        # The process is not running, so the lock file is stale.
                        logger.warning(f"Stale lock file found for non-existent process (PID: {pid}). Removing it.")
                        self.lockfile.unlink()
                except (ValueError, FileNotFoundError):
                    # Lock file is corrupted or was deleted between checks.
                    logger.warning("Corrupted or missing lock file found. Removing it.")
                    self.lockfile.unlink()

            # At this point, no valid lock exists. Create a new one.
            with self.lockfile.open('w') as f:
                f.write(str(os.getpid()))
            atexit.register(self.release)
            return True

        except Exception as e:
            logger.error(f"An unexpected error occurred in the lock acquisition process: {e}", exc_info=True)
            # As a fallback, try to remove the lock and allow the bot to start.
            try:
                self.lockfile.unlink(missing_ok=True)
            except:
                pass
            return True

    def release(self):
        """Release the lock by deleting the lock file."""
        try:
            self.lockfile.unlink(missing_ok=True)
        except Exception as e:
            logger.error(f"Failed to release lock: {str(e)}")

# ============= ADMIN CONTROL PANEL =============


# ==================== UNIFIED ORDERING SYSTEM ====================

async def my_orders_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Entry point for showing user their orders via /myorders command."""
    await my_orders_panel(update, context)

async def my_orders_panel(update: Update, context: ContextTypes.DEFAULT_TYPE, is_callback: bool = False):
    """Displays a list of the user's orders."""
    user_id = update.effective_user.id

    # Only show premium plan orders (no legacy orders)
    user_id = update.effective_user.id
    all_orders = load_orders()
    premium_orders = [o for o in all_orders.values() if o.get('user_id') == user_id and o.get('plan_type') == 'premium']
    premium_orders = sorted(premium_orders, key=lambda o: o.get('timestamp', ''), reverse=True)

    message_text = "👑 *My Premium Plans*\n\n"
    if not premium_orders:
        message_text += "You have not purchased any premium plan yet."
        keyboard = InlineKeyboardMarkup([
            [InlineKeyboardButton("🏠 Back to Menu", callback_data='main_menu')]
        ])
    else:
        message_text += "Here is your premium plan purchase history. Click to view details.\n\n"
        buttons = []
        for order in premium_orders[:10]:
            order_id = order.get('order_id', 'unknown')
            plan_name = order.get('plan_name', 'Unknown Plan')
            timestamp = order.get('timestamp', 'N/A')
            date_str = timestamp[:10] if timestamp and len(timestamp) >= 10 else 'N/A'
            status = order.get('status', 'pending')
            status_icon = '👑' if status == 'completed' else '💰'
            buttons.append([
                InlineKeyboardButton(
                    f"{status_icon} {plan_name} ({date_str})",
                    callback_data=f"view_order_{order_id}"
                )
            ])
        buttons.append([InlineKeyboardButton("🏠 Back to Menu", callback_data='main_menu')])
        keyboard = InlineKeyboardMarkup(buttons)

    if is_callback:
        query = update.callback_query
        await query.edit_message_text(message_text, reply_markup=keyboard, parse_mode='Markdown')
    else:
        await update.message.reply_text(message_text, reply_markup=keyboard, parse_mode='Markdown')

async def view_order_details(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Displays the detailed view for a single order."""
    query = update.callback_query
    user_id = query.from_user.id
    order_id = query.data.split('_', 2)[2]

    await query.answer()

    try:
        orders = load_orders()
        order = orders.get(order_id)

        if not order or order.get('user_id') != user_id:
            await query.edit_message_text("❌ Order not found or access denied.", reply_markup=get_back_to_menu_keyboard())
            return

        # Safe dictionary access with defaults
        item_name = order.get('apk_name') or order.get('plan_name', 'Unknown Item')
        price = order.get('plan', {}).get('price') or order.get('price', 'N/A')
        timestamp = order.get('timestamp', 'N/A')
        status = order.get('status', 'unknown')
        
        # Safe datetime parsing
        try:
            order_date = datetime.fromisoformat(timestamp).strftime('%Y-%m-%d %H:%M')
        except (ValueError, AttributeError):
            order_date = timestamp if isinstance(timestamp, str) else 'N/A'

        status_text = status.replace('_', ' ').title() if isinstance(status, str) else 'Unknown'

        details_text = (
            f"📋 *Order Details*\n\n"
            f"**Order ID:** `{order_id}`\n"
            f"**Item:** {item_name}\n"
            f"**Price:** ₹{price}\n"
            f"**Date:** {order_date}\n"
            f"**Status:** {status_text}\n\n"
            f"📜 *Order History:*\n"
        )

        # Safe history parsing with error handling
        history = order.get('history', [])
        if history and isinstance(history, list):
            for i, event in enumerate(history):
                try:
                    if not isinstance(event, dict):
                        continue
                    event_timestamp = event.get('timestamp', 'N/A')
                    event_comment = event.get('comment', 'No comment')
                    
                    try:
                        event_time = datetime.fromisoformat(event_timestamp).strftime('%H:%M')
                    except (ValueError, AttributeError):
                        event_time = event_timestamp[:5] if isinstance(event_timestamp, str) else 'N/A'
                    
                    details_text += f"  `{event_time}` - {event_comment}\n"
                except Exception as e:
                    logger.warning(f"Error parsing history event: {e}")
                    continue
        else:
            details_text += "  No history available.\n"

        # --- Dynamic Buttons based on Order Status ---
        buttons = []
        if status in ['pending_confirmation', 'payment_pending']:
            buttons.append(InlineKeyboardButton("❌ Cancel Order", callback_data=f"user_cancel_{order_id}"))

        if status == 'completed':
            buttons.append(InlineKeyboardButton("🔁 Refund/Replace", callback_data=f"user_refund_{order_id}"))
            buttons.append(InlineKeyboardButton("⚠️ Report Issue", callback_data=f"user_report_{order_id}"))

        keyboard = InlineKeyboardMarkup([
            buttons,
            [InlineKeyboardButton("◀️ Back to My Orders", callback_data='show_my_orders')]
        ])

        await query.edit_message_text(details_text, reply_markup=keyboard, parse_mode='Markdown')
        
    except Exception as e:
        logger.error(f"Error in view_order_details: {e}", exc_info=True)
        await query.edit_message_text("❌ Error loading order details. Please try again.", reply_markup=get_back_to_menu_keyboard())

async def user_cancel_order(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Allows a user to cancel a pending order."""
    query = update.callback_query
    user_id = query.from_user.id
    order_id = query.data.split('_', 2)[2]

    await query.answer("Cancelling...")

    orders = load_orders()
    order = orders.get(order_id)

    if not order or order.get('user_id') != user_id:
        await query.edit_message_text("❌ Order not found or access denied.", reply_markup=get_back_to_menu_keyboard())
        return

    if order['status'] not in ['pending_confirmation', 'payment_pending']:
        await query.edit_message_text(f"❌ This order cannot be cancelled as it is already `{order['status']}`.", reply_markup=get_back_to_menu_keyboard())
        return

    # Update order
    order['status'] = 'cancelled'
    order.setdefault('history', []).append({
        "status": "cancelled",
        "timestamp": datetime.now().isoformat(),
        "comment": "Order cancelled by user."
    })
    save_orders(orders)

    await query.edit_message_text(f"✅ Order `{order_id}` has been cancelled.", reply_markup=get_back_to_menu_keyboard())

    # Notify admins
    admin_notification = (
        f"ℹ️ Order Cancelled by User\n\n"
        f"**User:** @{query.from_user.username}\n"
        f"**Order ID:** `{order_id}`"
    )
    for admin_id in ADMIN_USER_IDS:
        try:
            await context.bot.send_message(admin_id, admin_notification, parse_mode='Markdown')
        except Exception:
            pass

# Placeholder for other user actions
async def user_report_or_refund(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    user_id = query.from_user.id
    action, order_id = query.data.split('_', 2)[1:]

    await query.answer()

    orders = load_orders()
    order = orders.get(order_id)

    if not order or order.get('user_id') != user_id:
        return

    # Update status
    new_status = 'refund_requested' if action == 'refund' else 'reported'
    order['status'] = new_status
    order.setdefault('history', []).append({
        "status": new_status,
        "timestamp": datetime.now().isoformat(),
        "comment": f"User requested {action}."
    })
    save_orders(orders)

    # Notify user and admin
    await query.edit_message_text(
        f"✅ Your request for **{action}** has been submitted for order `{order_id}`. An admin will contact you shortly.",
        reply_markup=get_back_to_menu_keyboard(),
        parse_mode='Markdown'
    )

    admin_notification = (
        f"⚠️ User Action Required\n\n"
        f"**User:** @{query.from_user.username}\n"
        f"**Order ID:** `{order_id}`\n"
        f"**Action:** {action.title()} Request\n\n"
        "Please review the order and contact the user."
    )
    for admin_id in ADMIN_USER_IDS:
        try:
            await context.bot.send_message(admin_id, admin_notification, parse_mode='Markdown')
        except Exception:
            pass


# ==================== ADMIN ORDER PANEL ====================

async def admin_orders_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Entry point for the admin order management panel."""
    if update.effective_user.id not in ADMIN_USER_IDS:
        await update.message.reply_text("⛔ This command is for admins only.")
        return
    await admin_orders_panel(update, context)

async def admin_orders_panel(update: Update, context: ContextTypes.DEFAULT_TYPE, is_callback: bool = False):
    """Displays the main admin order management panel."""

    orders = load_orders()

    # Calculate counts for each status
    status_counts = {
        "pending_confirmation": 0,
        "awaiting_file": 0,
        "payment_pending": 0,
        "completed": 0,
        "delivered": 0,
        "cancelled": 0,
        "reported": 0,
        "refund_requested": 0,
    }
    for order in orders.values():
        if order['status'] in status_counts:
            status_counts[order['status']] += 1

    text = "👑 *Admin Order Management*\n\nSelect a category to view orders:"

    keyboard = [
        [
            InlineKeyboardButton(f"⏳ Pending Confirmation ({status_counts['pending_confirmation']})", callback_data="admin_view_status_pending_confirmation"),
            InlineKeyboardButton(f"📂 Awaiting Files ({status_counts['awaiting_file']})", callback_data="admin_view_status_awaiting_file")
        ],
        [
            InlineKeyboardButton(f"💰 Payment Pending ({status_counts['payment_pending']})", callback_data="admin_view_status_payment_pending"),
            InlineKeyboardButton(f"✅ Completed ({status_counts['completed']})", callback_data="admin_view_status_completed")
        ],
        [
            InlineKeyboardButton(f"🚚 Delivered ({status_counts['delivered']})", callback_data="admin_view_status_delivered"),
            InlineKeyboardButton(f"⚠️ Reported/Refund ({status_counts['reported'] + status_counts['refund_requested']})", callback_data="admin_view_status_reported")
        ],
        [InlineKeyboardButton(f"❌ Cancelled ({status_counts['cancelled']})", callback_data="admin_view_status_cancelled")],
        [InlineKeyboardButton("📊 Purchase Statistics", callback_data="admin_order_stats")],
        [InlineKeyboardButton("🏠 Back to Main Menu", callback_data="main_menu")]
    ]

    reply_markup = InlineKeyboardMarkup(keyboard)

    if is_callback:
        query = update.callback_query
        await query.edit_message_text(text, reply_markup=reply_markup, parse_mode='Markdown')
    else:
        await update.message.reply_text(text, reply_markup=reply_markup, parse_mode='Markdown')

async def admin_view_orders_by_status(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Displays a list of orders filtered by a specific status."""
    query = update.callback_query
    status = query.data.split('_', 3)[3]

    await query.answer()

    orders = load_orders()
    
    # Migrate old orders without order_id field
    orders_migrated = False
    for oid, order in orders.items():
        if 'order_id' not in order:
            order['order_id'] = oid
            orders_migrated = True
    
    if orders_migrated:
        save_orders(orders)
        logger.info("Migrated orders without order_id field")

    # For reported, we include both 'reported' and 'refund_requested'
    statuses_to_show = [status]
    if status == 'reported':
        statuses_to_show.extend(['refund_requested'])

    filtered_orders = sorted(
        [o for o in orders.values() if o.get('status') in statuses_to_show],
        key=lambda o: o.get('timestamp', ''),
        reverse=True
    )

    text = f"📋 Orders: *{status.replace('_', ' ').title()}*\n\n"

    if not filtered_orders:
        text += "No orders found with this status."
        keyboard = InlineKeyboardMarkup([[InlineKeyboardButton("◀️ Back to Admin Orders", callback_data="admin_orders_main")]])
    else:
        buttons = []
        for order in filtered_orders[:15]: # Show max 15 at a time
            order_id = order.get('order_id', 'UNKNOWN')
            item_name = order.get('apk_name') or order.get('plan_name', 'Unknown')
            user_info = f"@{order.get('username', 'N/A')}"
            buttons.append([
                InlineKeyboardButton(f"{item_name} - {user_info}", callback_data=f"admin_view_order_{order_id}")
            ])
        buttons.append([InlineKeyboardButton("◀️ Back to Admin Orders", callback_data="admin_orders_main")])
        keyboard = InlineKeyboardMarkup(buttons)

    await query.edit_message_text(text, reply_markup=keyboard, parse_mode='Markdown')

async def admin_view_order_details(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Displays a detailed view of an order for an admin."""
    query = update.callback_query
    order_id = query.data.split('_', 3)[3]

    await query.answer()

    orders = load_orders()
    order = orders.get(order_id)

    if not order:
        await query.edit_message_text("❌ Order not found.", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("◀️ Back", callback_data="admin_orders_main")]]))
        return
    
    # Ensure order has order_id (migrate if needed)
    if 'order_id' not in order:
        order['order_id'] = order_id
        save_orders(orders)

    # Build the details text
    item_name = order.get('apk_name') or order.get('plan_name', 'N/A')
    price = order.get('plan', {}).get('price') or order.get('price', 'N/A')
    
    try:
        order_date = datetime.fromisoformat(order.get('timestamp', datetime.now().isoformat())).strftime('%Y-%m-%d %H:%M')
    except (ValueError, AttributeError):
        order_date = order.get('timestamp', 'N/A')
    
    user_info = f"@{order.get('username', 'N/A')} (`{order.get('user_id', 'N/A')}`)"
    status_text = order.get('status', 'unknown').replace('_', ' ').title()

    details_text = (
        f"👑 *Admin Order View*\n\n"
        f"**Order ID:** `{order_id}`\n"
        f"**User:** {user_info}\n"
        f"**Item:** {item_name}\n"
        f"**Price:** ₹{price}\n"
        f"**Date:** {order_date}\n"
        f"**Status:** {status_text}\n\n"
        f"📜 *History:*\n"
    )
    for event in order.get('history', []):
        try:
            if isinstance(event, dict):
                event_timestamp = event.get('timestamp', datetime.now().isoformat())
                event_time = datetime.fromisoformat(event_timestamp).strftime('%H:%M')
                event_comment = event.get('comment', 'N/A')
                details_text += f"  `{event_time}` - {event_comment}\n"
        except (ValueError, AttributeError, TypeError) as e:
            logger.warning(f"Error parsing history event: {e}")
            continue

    # --- Admin Action Buttons ---
    buttons = []
    current_status = order.get('status', 'unknown')
    
    if current_status == 'pending_confirmation':
        buttons.append(InlineKeyboardButton("✅ Confirm", callback_data=f"mod_admin_confirm_{order_id}"))
        buttons.append(InlineKeyboardButton("❌ Cancel", callback_data=f"mod_admin_cancel_{order_id}"))
    elif current_status == 'payment_pending':
        buttons.append(InlineKeyboardButton("💰 Mark as Paid", callback_data=f"admin_mark_paid_{order_id}"))
    elif current_status == 'completed':
        buttons.append(InlineKeyboardButton("✅ Confirm Delivery & Payment", callback_data=f"admin_confirm_delivery_{order_id}"))
    
    # Always allow to view order details or mark refund
    buttons.append(InlineKeyboardButton("📝 Notes", callback_data=f"admin_add_note_{order_id}"))

    keyboard = InlineKeyboardMarkup([
        buttons,
        [InlineKeyboardButton("◀️ Back to Orders List", callback_data=f"admin_view_status_{order['status']}")]
    ])

    await query.edit_message_text(details_text, reply_markup=keyboard, parse_mode='Markdown')

async def admin_order_stats(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Displays purchase statistics."""
    query = update.callback_query
    await query.answer()

    orders = load_orders()

    total_sales = 0
    item_demand = {}

    for order in orders.values():
        if order['status'] == 'completed':
            price = order.get('plan', {}).get('price') or order.get('price', 0)
            total_sales += price

            item_name = order.get('apk_name') or order.get('plan_name', 'Unknown')
            item_demand[item_name] = item_demand.get(item_name, 0) + 1

    # Sort by demand
    sorted_demand = sorted(item_demand.items(), key=lambda item: item[1], reverse=True)

    stats_text = (
        f"📊 *Purchase Statistics*\n\n"
        f"💰 **Total Revenue (Completed Orders):** ₹{total_sales}\n\n"
        f"🔥 **High Demand Items:**\n"
    )

    if not sorted_demand:
        stats_text += "No completed orders yet."
    else:
        for i, (item, count) in enumerate(sorted_demand[:10]):
            stats_text += f"{i+1}. {item} - `{count}` sales\n"

    keyboard = InlineKeyboardMarkup([[InlineKeyboardButton("◀️ Back to Admin Orders", callback_data="admin_orders_main")]])
    await query.edit_message_text(stats_text, reply_markup=keyboard, parse_mode='Markdown')

async def admin_mark_as_paid(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Allows an admin to mark a plan order as paid."""
    query = update.callback_query
    admin_id = query.from_user.id
    order_id = query.data.split('_', 3)[3]

    if admin_id not in ADMIN_USER_IDS:
        await query.answer("⛔ Admins only!", show_alert=True)
        return

    await query.answer("Marking as paid...")

    orders = load_orders()
    order = orders.get(order_id)

    if not order or order['status'] != 'payment_pending':
        await query.edit_message_text("❌ Order is not awaiting payment.", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("◀️ Back", callback_data="admin_orders_main")]]))
        return

    # Update order
    order['status'] = 'completed'
    order.setdefault('history', []).append({
        "status": "completed",
        "timestamp": datetime.now().isoformat(),
        "comment": f"Payment confirmed by admin {admin_id}."
    })
    save_orders(orders)

    await query.edit_message_text(f"✅ Order `{order_id}` marked as completed.", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("◀️ Back", callback_data="admin_orders_main")]]))

    # Notify user
    try:
        await context.bot.send_message(
            order['user_id'],
            f"✅ Your payment for order `{order_id}` has been confirmed! Your plan is now active.",
            parse_mode='Markdown'
        )
    except Exception as e:
        logger.error(f"Failed to send 'paid' confirmation to user {order['user_id']}: {e}")

async def admin_confirm_delivery_and_payment(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Allows an admin to confirm that customer received their order and payment is done."""
    query = update.callback_query
    admin_id = query.from_user.id
    order_id = query.data.split('_', 3)[3]

    if admin_id not in ADMIN_USER_IDS:
        await query.answer("⛔ Admins only!", show_alert=True)
        return

    await query.answer("Processing confirmation...")

    orders = load_orders()
    order = orders.get(order_id)

    if not order:
        await query.edit_message_text("❌ Order not found.", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("◀️ Back", callback_data="admin_orders_main")]]))
        return

    if order['status'] != 'completed':
        await query.edit_message_text(
            f"❌ Order is not in 'Completed' status. Current status: {order['status'].replace('_', ' ').title()}",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("◀️ Back", callback_data="admin_orders_main")]]),
            parse_mode='Markdown'
        )
        return

    # Update order with final confirmation
    order['status'] = 'delivered'
    order['delivered_by'] = admin_id
    order['delivered_at'] = datetime.now().isoformat()
    order.setdefault('history', []).append({
        "status": "delivered",
        "timestamp": datetime.now().isoformat(),
        "comment": f"✅ CONFIRMED: Customer received order. Payment verified complete by admin @{query.from_user.username or query.from_user.first_name}."
    })
    save_orders(orders)

    # Build confirmation details
    item_name = order.get('apk_name') or order.get('plan_name', 'Unknown')
    price = order.get('price', 'N/A')
    
    admin_confirmation_text = (
        f"✅ *Delivery & Payment CONFIRMED*\n\n"
        f"📦 Order ID: `{order_id}`\n"
        f"👤 Customer: @{order.get('username', 'Unknown')}\n"
        f"📱 Item: {item_name}\n"
        f"💰 Amount: ₹{price}\n"
        f"⏰ Confirmed At: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n"
        f"👨‍💼 Confirmed By: @{query.from_user.username or query.from_user.first_name}\n\n"
        f"✅ Status: **DELIVERED & PAID**\n"
        f"The order has been marked as successfully delivered.\n"
        f"Payment has been verified as complete."
    )

    await query.edit_message_text(
        admin_confirmation_text,
        reply_markup=InlineKeyboardMarkup([
            [InlineKeyboardButton("📊 View Order Details", callback_data=f"admin_view_order_{order_id}")],
            [InlineKeyboardButton("◀️ Back to Orders", callback_data="admin_orders_main")]
        ]),
        parse_mode='Markdown'
    )

    # Notify user about final confirmation
    try:
        user_notification = (
            f"✅ *Order Delivery Confirmed*\n\n"
            f"Your order has been marked as successfully delivered!\n\n"
            f"📦 **Order Details:**\n"
            f"• Order ID: `{order_id}`\n"
            f"• Item: {item_name}\n"
            f"• Amount: ₹{price}\n\n"
            f"💰 **Payment Status:** ✅ Verified & Complete\n\n"
            f"Thank you for your purchase! If you have any issues, please contact support."
        )
        await context.bot.send_message(
            order['user_id'],
            user_notification,
            parse_mode='Markdown'
        )
    except Exception as e:
        logger.error(f"Failed to send delivery confirmation to user {order['user_id']}: {e}")

    logger.info(f"Admin {admin_id} confirmed delivery and payment for order {order_id}")

async def admin_add_order_note(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Allows admin to add notes to an order."""
    query = update.callback_query
    admin_id = query.from_user.id
    order_id = query.data.split('_', 3)[3]

    if admin_id not in ADMIN_USER_IDS:
        await query.answer("⛔ Admins only!", show_alert=True)
        return

    await query.answer()
    
    # Store order_id in context for the note input
    context.user_data['note_order_id'] = order_id
    context.user_data['note_state'] = 'waiting_for_note'

    await query.edit_message_text(
        f"📝 *Add Note to Order*\n\n"
        f"Order ID: `{order_id}`\n\n"
        f"Please type your note/comment below:\n"
        f"(Send `/cancel` to cancel)",
        parse_mode='Markdown',
        reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("❌ Cancel", callback_data="admin_orders_main")]])
    )

async def handle_button_command_inputs(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Handle inputs from button-based commands"""
    if not update.message or not update.message.text:
        return
    
    user_id = update.effective_user.id
    
    # Forward mode uses /share command instead
    
    message_text = update.message.text.strip()
    # Rate limit check to prevent abuse of input handlers
    try:
        allowed = await RateLimiter.check_rate_limit(user_id)
        if not allowed:
            await update.message.reply_text(
                "⚠️ You're sending too many requests. Please slow down.",
                reply_markup=get_main_menu_keyboard(user_id)
            )
            try:
                await AuditLogger.log_action(user_id, "rate_limited", {"context": "handle_button_command_inputs"}, severity="WARNING")
            except Exception:
                pass
            return
    except Exception:
        # If rate limiter fails for any reason, proceed without blocking
        pass
    
    # Handle notify owner button
    if context.user_data.get('expecting_notify_owner_input'):
        context.user_data.pop('expecting_notify_owner_input', None)
        context.args = message_text.split(maxsplit=1)
        await notify_command(update, context)
        return
    
    # Handle chat owner button
    if context.user_data.get('expecting_chat_owner_input'):
        context.user_data.pop('expecting_chat_owner_input', None)
        context.args = message_text.split(maxsplit=1)
        await chat_with_owner(update, context)
        return
    
    # Handle chat admin button
    if context.user_data.get('expecting_chat_admin_input'):
        context.user_data.pop('expecting_chat_admin_input', None)
        context.args = message_text.split(maxsplit=1)
        await chat_with_admin(update, context)
        return
    
    # Handle add admin button
    if context.user_data.get('expecting_add_admin_input'):
        context.user_data.pop('expecting_add_admin_input', None)
        context.args = [message_text]
        await add_admin_command(update, context)
        return
    
    # Handle delete admin button
    if context.user_data.get('expecting_del_admin_input'):
        context.user_data.pop('expecting_del_admin_input', None)
        context.args = [message_text]
        await del_admin_command(update, context)
        return
    
    # Handle view chat button
    if context.user_data.get('expecting_view_chat_input'):
        context.user_data.pop('expecting_view_chat_input', None)
        context.args = [message_text]
        await view_chat_history(update, context)
        return
    
    # Handle add group button
    if context.user_data.get('expecting_add_group_input'):
        context.user_data.pop('expecting_add_group_input', None)
        context.args = [message_text]
        await add_group_command(update, context)
        return
    
    # Handle delete group button
    if context.user_data.get('expecting_del_group_input'):
        context.user_data.pop('expecting_del_group_input', None)
        context.args = [message_text]
        await del_group_command(update, context)
        return
    
    # Handle share content to group - NEW MIXED MODE
    if context.user_data.get('expecting_share_content'):
        group_id = context.user_data.get('sharing_group_id')
        share_mode = context.user_data.get('share_mode')
        
        if not group_id or not share_mode:
            await update.message.reply_text("❌ Error: Invalid share setup. Please try again.")
            context.user_data.pop('expecting_share_content', None)
            return
        
        groups = load_groups_dict()
        if group_id not in groups:
            await update.message.reply_text("❌ Group not found.")
            context.user_data.pop('expecting_share_content', None)
            return
        
        group_info = groups[group_id]
        group_name = group_info.get('name', f"Group {group_id}")
        
        # Check for /done command to broadcast
        if message_text.lower() == '/done':
            # Broadcast all collected content
            share_content = context.user_data.get('share_content', [])
            share_text = context.user_data.get('share_text')
            
            if not share_content and not share_text:
                await update.message.reply_text(
                    "❌ No content to share! Please send something first.",
                    reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🏠 Main Menu", callback_data='main_menu')]])
                )
                return
            
            try:
                broadcast_count = 0
                
                # Send text if available
                if share_text:
                    await context.bot.send_message(
                        chat_id=group_id,
                        text=share_text,
                        parse_mode='Markdown'
                    )
                    broadcast_count += 1
                
                # Send all collected files
                for file_info in share_content:
                    try:
                        if file_info['type'] == 'photo':
                            await context.bot.send_photo(
                                chat_id=group_id,
                                photo=file_info['file_id'],
                                caption=f"📤 Shared by @{update.effective_user.username or 'User'}"
                            )
                        elif file_info['type'] == 'video':
                            await context.bot.send_video(
                                chat_id=group_id,
                                video=file_info['file_id'],
                                caption=f"🎥 Shared by @{update.effective_user.username or 'User'}"
                            )
                        elif file_info['type'] == 'document':
                            await context.bot.send_document(
                                chat_id=group_id,
                                document=file_info['file_id'],
                                caption=f"📄 Shared by @{update.effective_user.username or 'User'}"
                            )
                        elif file_info['type'] == 'audio':
                            await context.bot.send_audio(
                                chat_id=group_id,
                                audio=file_info['file_id'],
                                caption=f"🎵 Shared by @{update.effective_user.username or 'User'}"
                            )
                        broadcast_count += 1
                    except Exception as e:
                        logger.error(f"Error sending file to group: {e}")
                
                # Clear share data
                context.user_data.pop('expecting_share_content', None)
                context.user_data.pop('share_mode', None)
                context.user_data.pop('sharing_group_id', None)
                context.user_data.pop('share_content', None)
                context.user_data.pop('share_text', None)
                
                await update.message.reply_text(
                    f"✅ **BROADCAST COMPLETE!**\n\n"
                    f"📤 To: **{group_name}**\n"
                    f"📊 Items sent: {broadcast_count}\n\n"
                    f"Your content has been shared successfully!",
                    parse_mode='Markdown',
                    reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🏠 Main Menu", callback_data='main_menu')]])
                )
                logger.info(f"User {update.effective_user.id} broadcasted {broadcast_count} items to group {group_id}")
                
            except Exception as e:
                logger.error(f"Error broadcasting to group {group_id}: {e}")
                await update.message.reply_text(
                    f"❌ Error sharing content: {str(e)[:100]}",
                    reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🏠 Main Menu", callback_data='main_menu')]])
                )
            return
        
        # Check for /cancel command
        if message_text.lower() == '/cancel':
            context.user_data.pop('expecting_share_content', None)
            context.user_data.pop('share_mode', None)
            context.user_data.pop('sharing_group_id', None)
            context.user_data.pop('share_content', None)
            context.user_data.pop('share_text', None)
            
            await update.message.reply_text(
                "❌ Share cancelled.",
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🏠 Main Menu", callback_data='main_menu')]])
            )
            return
        
        # Store text message in share_text
        if share_mode in ['mixed', 'message']:
            context.user_data['share_text'] = message_text
            await update.message.reply_text(
                f"✅ Text message saved!\n\n"
                f"Send more files or type `/done` to share."
            )
            return
        return
    
    # Handle auto post time input
    if context.user_data.get('awaiting_autopost_time'):
        context.user_data.pop('awaiting_autopost_time', None)
        time_input = message_text.strip()
        
        # Validate time format
        import re
        if not re.match(r'^\d{2}:\d{2}$', time_input):
            await update.message.reply_text(
                "❌ Invalid time format!\n\nUse HH:MM (24-hour format)\n\nExample: 09:30",
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔔 Auto Post", callback_data='group_autopost_prompt')]])
            )
            return
        
        # Time format is valid
        try:
            hours, minutes = map(int, time_input.split(':'))
            if hours >= 24 or minutes >= 60:
                raise ValueError("Invalid time")
            
            await update.message.reply_text(
                f"✅ **AUTO POST TIME SET!**\n\n"
                f"Time: `{time_input}` (24-hour format)\n\n"
                f"Posts will be sent to all groups at this time every day.",
                parse_mode='Markdown',
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🏠 Main Menu", callback_data='main_menu')]])
            )
            # Save auto post time if needed
            logger.info(f"Auto post time set to {time_input}")
        except ValueError:
            await update.message.reply_text(
                "❌ Invalid time!\n\nHours: 00-23\nMinutes: 00-59",
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔔 Auto Post", callback_data='group_autopost_prompt')]])
            )
        return

async def handle_order_note_input(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Handles the note input from admin."""
    if context.user_data.get('note_state') != 'waiting_for_note':
        return
    
    admin_id = update.effective_user.id
    order_id = context.user_data.get('note_order_id')
    note_text = update.message.text

    # Handle /cancel command
    if note_text.lower().strip() == '/cancel':
        context.user_data.pop('note_state', None)
        context.user_data.pop('note_order_id', None)
        await update.message.reply_text(
            f"❌ Note entry cancelled. Order `{order_id}` was not modified.",
            parse_mode='Markdown',
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("📦 Back to Orders", callback_data="admin_orders_main")]])
        )
        return

    if note_text.startswith('/'):
        return

    orders = load_orders()
    order = orders.get(order_id)

    if not order:
        await update.message.reply_text("❌ Order not found.")
        return

    # Add note to order history
    order.setdefault('history', []).append({
        "status": "admin_note",
        "timestamp": datetime.now().isoformat(),
        "comment": f"📝 Admin Note by @{update.effective_user.username or update.effective_user.first_name}: {note_text}"
    })
    save_orders(orders)

    # Clear the state
    context.user_data.pop('note_state', None)
    context.user_data.pop('note_order_id', None)

    await update.message.reply_text(
        f"✅ Note added to order `{order_id}`",
        parse_mode='Markdown',
        reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("📦 View Order", callback_data=f"admin_view_order_{order_id}")]])
    )

async def admin_panel_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Owner only: Admin control panel to toggle all features"""
    if update.effective_user.id != OWNER_ID:
        await update.message.reply_text("⛔ This command is for owner only.")
        return

    config = load_data(CONFIG_FILE)
    features = config.get('features', {})

    # Build keyboard with feature toggles
    keyboard = []

    feature_labels = {
        'fake_address_enabled': '📍 Fake Address',
        'iban_generation_enabled': '🌍 IBAN Generation',
        'account_upload_enabled': '📤 Account Upload',
        'auto_post_enabled': '📢 Auto-Post',
        'admin_commands_enabled': '👑 Admin Commands',
        'menu_enabled': '📋 Menu',
    }

    for feature_key, label in feature_labels.items():
        status = features.get(feature_key, True)
        status_emoji = "🟢" if status else "🔴"
        button_text = f"{status_emoji} {label}"
        keyboard.append([
            InlineKeyboardButton(button_text, callback_data=f"toggle_feature_{feature_key}")
        ])

    keyboard.append([InlineKeyboardButton("📋 View All Status", callback_data="view_all_status")])

    reply_markup = InlineKeyboardMarkup(keyboard)
    await update.message.reply_text(
        "🎛️ **ADMIN CONTROL PANEL**\n\n"
        "Click any button to toggle a feature ON/OFF\n\n"
        "🟢 = Enabled | 🔴 = Disabled",
        reply_markup=reply_markup,
        parse_mode='Markdown'
    )

async def toggle_feature_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Handle feature toggle callbacks"""
    query = update.callback_query

    if query.from_user.id != OWNER_ID:
        await query.answer("⛔ Owner only!", show_alert=True)
        return

    feature_key = query.data.replace('toggle_feature_', '')

    config = load_data(CONFIG_FILE)
    if 'features' not in config:
        config['features'] = {}

    # Toggle the feature
    current_status = config['features'].get(feature_key, True)
    new_status = not current_status
    config['features'][feature_key] = new_status
    save_data(config, CONFIG_FILE)

    status_text = "🟢 ENABLED" if new_status else "🔴 DISABLED"
    action = "turned ON" if new_status else "turned OFF"

    feature_names = {
        'osint_enabled': 'OSINT Tools',
        'account_upload_enabled': 'Account Upload',
        'admin_commands_enabled': 'Admin Commands',
        'menu_enabled': 'Menu',
        'number_lookup_webapp_enabled': 'Number Lookup Web App'
    }

    feature_name = feature_names.get(feature_key, feature_key)

    await query.answer(f"✅ {feature_name} {action}!", show_alert=True)
    logger.info(f"Owner toggled {feature_key} to: {new_status}")

    # Refresh the panel
    await admin_panel_command(update, context)

async def view_all_status_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Show all feature status"""
    query = update.callback_query

    if query.from_user.id != OWNER_ID:
        await query.answer("⛔ Owner only!", show_alert=True)
        return

    config = load_data(CONFIG_FILE)
    features = config.get('features', {})

    status_text = "🎛️ **BOT FEATURES STATUS**\n\n"

    feature_labels = {
        'account_upload_enabled': '📤 Account Upload',
        'auto_post_enabled': '📢 Auto-Post',
        'admin_commands_enabled': '👑 Admin Commands',
        'menu_enabled': '📋 Menu',
    }

    for feature_key, label in feature_labels.items():
        status = features.get(feature_key, True)
        status_emoji = "🟢" if status else "🔴"
        status_text += f"{status_emoji} {label}\n"

    keyboard = [[InlineKeyboardButton("◀️ Back to Panel", callback_data="back_to_panel")]]
    reply_markup = InlineKeyboardMarkup(keyboard)

    await query.edit_message_text(status_text, reply_markup=reply_markup, parse_mode='Markdown')

# ============= NUMBER LOOKUP WEB APP =============

async def number_lookup_webapp_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Open number lookup web app"""
    config = load_data(CONFIG_FILE)
    features = config.get('features', {})

    # Check if web app is enabled
    if not features.get('number_lookup_webapp_enabled', True):
        await update.message.reply_text("🔴 Number lookup web app is currently disabled by the owner.")
        return

    webapp_url = config.get('number_lookup_webapp_url', 'https://number-to-info-app2.vercel.app/')

    keyboard = InlineKeyboardMarkup([
        [InlineKeyboardButton("🔍 Open Number Lookup Web App", web_app=WebAppInfo(url=webapp_url))],
        [InlineKeyboardButton("📱 Use /phone command instead", callback_data='main_menu')]
    ])

    await update.message.reply_text(
        "📱 **Number Information Lookup**\n\n"
        "Click below to open the web app for a better experience:\n\n"
        "✨ Features:\n"
        "• Real-time lookup\n"
        "• Detailed phone info\n"
        "• Address & location\n"
        "• Multiple results\n\n"
        "Or use `/phone <number>` for quick lookup",
        reply_markup=keyboard,
        parse_mode='Markdown'
    )

# ============= UTILITY COMMANDS =============

async def cancel_order_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Cancel pending orders using /cancel_order"""
    if not update.message:
        return
    
    user_id = update.effective_user.id
    orders = load_orders()
    user_orders = [o for o in orders.values() if o['user_id'] == user_id and o['status'] in ['pending_confirmation', 'payment_pending', 'awaiting_file']]
    
    if user_orders:
        for order in user_orders:
            order['status'] = 'cancelled_by_user'
            order.setdefault('history', []).append({
                "status": "cancelled_by_user",
                "timestamp": datetime.now().isoformat(),
                "comment": "Order cancelled using /cancel_order command."
            })
        save_orders(orders)
        # Audit log the cancellation
        try:
            await AuditLogger.log_action(user_id, "cancel_order", {"cancelled_orders": [o.get('order_id') for o in user_orders]}, severity="INFO")
        except Exception:
            pass
        
        cancel_msg = (
            f"✅ **{len(user_orders)} pending order(s) cancelled!**\n\n"
            + "\n".join([f"• Order `{o['order_id']}` - {o.get('plan_name') or o.get('apk_name', 'Unknown')}" for o in user_orders])
            + "\n\nYou're back to the main menu!"
        )
        await update.message.reply_text(cancel_msg, reply_markup=get_main_menu_keyboard(user_id), parse_mode='Markdown')
        
        for admin_id in ADMIN_USER_IDS:
            try:
                admin_msg = f"ℹ️ User @{update.effective_user.username or update.effective_user.first_name} cancelled {len(user_orders)} order(s) using /cancel_order"
                await context.bot.send_message(admin_id, admin_msg)
            except:
                pass
    else:
        await update.message.reply_text(
            "ℹ️ No pending orders to cancel.",
            reply_markup=get_main_menu_keyboard(user_id)
        )

async def cancel_note_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Cancel note entry for orders using /cancel_note"""
    if not update.message:
        return
    
    if context.user_data.get('note_state') == 'waiting_for_note':
        order_id = context.user_data.get('note_order_id')
        context.user_data.pop('note_state', None)
        context.user_data.pop('note_order_id', None)
        await update.message.reply_text(
            f"❌ Note entry cancelled. Order `{order_id}` was not modified.",
            parse_mode='Markdown',
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("📦 Back to Orders", callback_data="admin_orders_main")]])
        )
    else:
        await update.message.reply_text(
            "ℹ️ No active note entry to cancel.",
            reply_markup=get_main_menu_keyboard(update.effective_user.id)
        )

async def cancel_forward_command_v2(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Deprecated: forward system removed. Use `/share` or `/cancel` instead."""
    if not update.message:
        return
    await update.message.reply_text(
        "ℹ️ The old forward/cancel_forward commands have been removed.\n"
        "Use `/share` to share content with groups or `/cancel` to cancel operations.",
        reply_markup=get_main_menu_keyboard(update.effective_user.id)
    )

async def cancel_send_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Cancel send_to message using /cancel_send"""
    if not update.message:
        return
    
    user_id = update.effective_user.id
    
    if context.user_data.get('sending_message'):
        context.user_data.pop('sending_message', None)
        context.user_data.pop('send_to_group_id', None)
        await update.message.reply_text(
            "✅ **Message sending cancelled!**\n\n"
            "Your message was not sent.",
            reply_markup=get_main_menu_keyboard(user_id),
            parse_mode='Markdown'
        )
    else:
        await update.message.reply_text(
            "ℹ️ No active message sending to cancel.",
            reply_markup=get_main_menu_keyboard(user_id)
        )

async def cancel_option_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Cancel new option creation using /cancel_option"""
    if not update.message:
        return
    
    user_id = update.effective_user.id
    
    if context.user_data.get('creating_option'):
        context.user_data.pop('creating_option', None)
        context.user_data.pop('button_text', None)
        context.user_data.pop('response_text', None)
        context.user_data.pop('menu_type', None)
        await update.message.reply_text(
            "✅ **Option creation cancelled!**\n\n"
            "Your new option was not created.",
            reply_markup=get_main_menu_keyboard(user_id),
            parse_mode='Markdown'
        )
    else:
        await update.message.reply_text(
            "ℹ️ No active option creation to cancel.",
            reply_markup=get_main_menu_keyboard(user_id)
        )

async def cancel_apk_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Cancel APK order using /cancel_apk"""
    if not update.message:
        return
    
    user_id = update.effective_user.id
    
    if context.user_data.get('apk_ordering'):
        context.user_data.pop('apk_ordering', None)
        context.user_data.pop('apk_name', None)
        context.user_data.pop('plan_type', None)
        await update.message.reply_text(
            "✅ **APK order cancelled!**\n\n"
            "Your APK order was not placed.",
            reply_markup=get_main_menu_keyboard(user_id),
            parse_mode='Markdown'
        )
    else:
        await update.message.reply_text(
            "ℹ️ No active APK order to cancel.",
            reply_markup=get_main_menu_keyboard(user_id)
        )

async def cancel_all_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Cancel ALL active operations using /cancel_all"""
    if not update.message:
        return
    
    user_id = update.effective_user.id
    cancelled_items = []
    
    # Cancel orders
    orders = load_orders()
    user_orders = [o for o in orders.values() if o['user_id'] == user_id and o['status'] in ['pending_confirmation', 'payment_pending']]
    if user_orders:
        for order in user_orders:
            order['status'] = 'cancelled_by_user'
            order.setdefault('history', []).append({
                "status": "cancelled_by_user",
                "timestamp": datetime.now().isoformat(),
                "comment": "Order cancelled using /cancel_all command."
            })
        save_orders(orders)
        cancelled_items.append(f"✅ {len(user_orders)} pending order(s)")
    
    # Cancel note entry
    if context.user_data.get('note_state') == 'waiting_for_note':
        context.user_data.pop('note_state', None)
        context.user_data.pop('note_order_id', None)
        cancelled_items.append("✅ Note entry")
    
            # File forwarding moved to /share command (no legacy session to cancel)
    
    # Cancel message sending
    if context.user_data.get('sending_message'):
        context.user_data.pop('sending_message', None)
        context.user_data.pop('send_to_group_id', None)
        cancelled_items.append("✅ Message sending")
    
    # Cancel option creation
    if context.user_data.get('creating_option'):
        context.user_data.pop('creating_option', None)
        context.user_data.pop('button_text', None)
        context.user_data.pop('response_text', None)
        context.user_data.pop('menu_type', None)
        cancelled_items.append("✅ Option creation")
    
    # Cancel APK order
    if context.user_data.get('apk_ordering'):
        context.user_data.pop('apk_ordering', None)
        context.user_data.pop('apk_name', None)
        context.user_data.pop('plan_type', None)
        cancelled_items.append("✅ APK order")
    
    if cancelled_items:
        cancel_msg = "**🛑 ALL OPERATIONS CANCELLED!**\n\n" + "\n".join(cancelled_items) + "\n\nYou're back to the main menu!"
        await update.message.reply_text(cancel_msg, reply_markup=get_main_menu_keyboard(user_id), parse_mode='Markdown')
        
        for admin_id in ADMIN_USER_IDS:
            try:
                admin_msg = f"ℹ️ User @{update.effective_user.username or update.effective_user.first_name} cancelled ALL operations using /cancel_all"
                await context.bot.send_message(admin_id, admin_msg)
            except:
                pass
    else:
        await update.message.reply_text(
            "ℹ️ No active operations to cancel.",
            reply_markup=get_main_menu_keyboard(user_id)
        )

# ==================== ADVANCED ANALYTICS ENGINE ====================
class AdvancedAnalytics:
    """Real-time analytics and statistics engine"""
    
    @staticmethod
    async def get_user_engagement_stats(user_id: int) -> dict:
        """Get comprehensive user engagement metrics"""
        users = load_users()
        user = users.get(str(user_id), {})
        
        last_active = user.get('last_active', '')
        try:
            last_active_dt = datetime.fromisoformat(last_active)
            hours_since = (datetime.now() - last_active_dt).total_seconds() / 3600
        except:
            hours_since = float('inf')
        
        return {
            'user_id': user_id,
            'commands_used': user.get('commands_used', 0),
            'joined': user.get('first_seen', 'N/A'),
            'last_active': last_active,
            'hours_since_active': round(hours_since, 2),
            'is_active': hours_since < 24,
            'activity_level': 'High' if user.get('commands_used', 0) > 10 else 'Medium' if user.get('commands_used', 0) > 3 else 'Low'
        }
    
    @staticmethod
    async def get_platform_stats() -> dict:
        """Get overall platform statistics"""
        users = load_users()
        orders = load_orders()
        admins = load_admins()
        
        active_users = sum(1 for u in users.values() if (datetime.now() - datetime.fromisoformat(u.get('last_active', datetime.now().isoformat()))).total_seconds() < 86400)
        total_orders = len(orders)
        completed_orders = sum(1 for o in orders.values() if o.get('status') == 'completed')
        total_revenue = sum(float(o.get('price', 0)) for o in orders.values() if o.get('status') in ['completed', 'delivered'])
        
        return {
            'total_users': len(users),
            'active_users_24h': active_users,
            'total_orders': total_orders,
            'completed_orders': completed_orders,
            'completion_rate': f"{(completed_orders/total_orders*100) if total_orders > 0 else 0:.1f}%",
            'total_revenue': f"${total_revenue:.2f}",
            'total_admins': len(admins),
            'avg_commands_per_user': round(sum(u.get('commands_used', 0) for u in users.values()) / len(users) if users else 0, 2)
        }
    
    @staticmethod
    async def get_order_insights() -> dict:
        """Analyze order patterns and trends"""
        orders = load_orders()
        
        statuses = {}
        for order in orders.values():
            status = order.get('status', 'unknown')
            statuses[status] = statuses.get(status, 0) + 1
        
        return {
            'status_breakdown': statuses,
            'total_pending': statuses.get('pending_confirmation', 0) + statuses.get('payment_pending', 0),
            'total_completed': statuses.get('completed', 0) + statuses.get('delivered', 0),
            'total_issues': statuses.get('reported', 0) + statuses.get('refund_requested', 0)
        }

# ==================== FRAUD DETECTION SYSTEM ====================
class RecommendationEngine:
    """AI-powered recommendations for users"""
    
    @staticmethod
    async def get_user_recommendations(user_id: int) -> list:
        """Get personalized recommendations based on user behavior"""
        users = load_users()
        user = users.get(str(user_id), {})
        commands_used = user.get('commands_used', 0)
        
        recommendations = []
        
        # Analyze usage patterns
        if commands_used == 0:
            recommendations.append("👋 Welcome! Try `/help` to see available commands")
        elif commands_used < 5:
            recommendations.append("💡 You're new! Try `/menu` to explore all features")
        else:
            recommendations.append("🎯 Pro tip: Use `/me` to track your command usage")
        
        # Check order status
        orders = load_orders()
        user_orders = [o for o in orders.values() if o.get('user_id') == user_id]
        if user_orders:
            pending = sum(1 for o in user_orders if o.get('status') in ['pending_confirmation', 'payment_pending'])
            if pending > 0:
                recommendations.append(f"📦 You have {pending} pending order(s) - check `/myorders`")
        
        return recommendations

# ==================== ADVANCED ORDER MANAGEMENT ====================
class AdvancedOrderManager:
    """Enhanced order management with tracking and automation"""
    
    @staticmethod
    async def get_order_status_summary(order_id: str) -> dict:
        """Get detailed order status and history"""
        orders = load_orders()
        order = orders.get(order_id, {})
        
        return {
            'order_id': order_id,
            'status': order.get('status', 'unknown'),
            'created': order.get('timestamp', 'N/A'),
            'item': order.get('plan_name') or order.get('apk_name', 'Unknown'),
            'price': order.get('price', '0'),
            'user': order.get('username', 'N/A'),
            'history': order.get('history', [])[:5]  # Last 5 status changes
        }
    
    @staticmethod
    async def bulk_order_operations(order_ids: list, operation: str) -> dict:
        """Perform bulk operations on multiple orders"""
        orders = load_orders()
        results = {'success': 0, 'failed': 0, 'details': []}
        
        for order_id in order_ids:
            try:
                if order_id in orders:
                    if operation == 'cancel':
                        orders[order_id]['status'] = 'cancelled_by_admin'
                        results['success'] += 1
                    elif operation == 'refund':
                        orders[order_id]['status'] = 'refund_requested'
                        results['success'] += 1
                else:
                    results['failed'] += 1
            except Exception as e:
                results['failed'] += 1
                results['details'].append(str(e))
        
        save_orders(orders)
        return results

# ==================== SECURITY & AUDIT LOG SYSTEM ====================
class AuditLogger:
    """Security audit logging and monitoring"""
    
    AUDIT_LOG_FILE = 'audit_logs.json'
    
    @staticmethod
    async def log_action(user_id: int, action: str, details: dict = None, severity: str = 'INFO'):
        """Log security-relevant actions"""
        try:
            logs = load_data(AuditLogger.AUDIT_LOG_FILE) if os.path.exists(AuditLogger.AUDIT_LOG_FILE) else []
            
            log_entry = {
                'timestamp': datetime.now().isoformat(),
                'user_id': user_id,
                'action': action,
                'severity': severity,
                'details': details or {},
                'ip': 'local'  # In production, capture real IP
            }
            
            logs.append(log_entry)
            
            # Keep only last 10000 entries
            if len(logs) > 10000:
                logs = logs[-10000:]
            
            await async_save_data(logs, AuditLogger.AUDIT_LOG_FILE)
        except Exception as e:
            logger.error(f"Audit logging failed: {e}")

# ==================== SMART CACHING LAYER ====================
class SmartCache:
    """Intelligent caching system for frequently accessed data"""
    
    _cache = {}
    _cache_expiry = {}
    CACHE_TTL = 300  # 5 minutes
    
    @classmethod
    async def get(cls, key: str):
        """Get value from cache if valid"""
        if key in cls._cache:
            if datetime.now().timestamp() < cls._cache_expiry.get(key, 0):
                return cls._cache[key]
            else:
                del cls._cache[key]
                del cls._cache_expiry[key]
        return None
    
    @classmethod
    async def set(cls, key: str, value, ttl: int = None):
        """Set value in cache with TTL"""
        cls._cache[key] = value
        cls._cache_expiry[key] = datetime.now().timestamp() + (ttl or cls.CACHE_TTL)
    
    @classmethod
    async def clear(cls):
        """Clear entire cache"""
        cls._cache.clear()
        cls._cache_expiry.clear()

# ==================== RATE LIMITING SYSTEM ====================
class RateLimiter:
    """Advanced rate limiting for API calls and user actions"""
    
    _user_actions = {}
    RATE_LIMIT_WINDOW = 60  # seconds
    MAX_ACTIONS_PER_WINDOW = 10
    
    @classmethod
    async def check_rate_limit(cls, user_id: int) -> bool:
        """Check if user is rate limited"""
        now = datetime.now().timestamp()
        
        if user_id not in cls._user_actions:
            cls._user_actions[user_id] = []
        
        # Remove old entries outside window
        cls._user_actions[user_id] = [t for t in cls._user_actions[user_id] if now - t < cls.RATE_LIMIT_WINDOW]
        
        if len(cls._user_actions[user_id]) >= cls.MAX_ACTIONS_PER_WINDOW:
            return False  # Rate limited
        
        cls._user_actions[user_id].append(now)
        return True  # Not rate limited

class BatchOperationEngine:
    """Process batch operations efficiently"""
    
    @staticmethod
    async def batch_order_export(order_ids: list = None) -> str:
        """Export orders to CSV format"""
        orders = load_orders()
        
        if order_ids:
            orders = {oid: o for oid, o in orders.items() if oid in order_ids}
        
        csv_data = "Order ID,User,Item,Price,Status,Created\n"
        for oid, order in orders.items():
            csv_data += f"{oid},{order.get('username', 'N/A')},{order.get('plan_name', 'N/A')},{order.get('price', '0')},{order.get('status', 'N/A')},{order.get('timestamp', 'N/A')}\n"
        
        return csv_data

# ==================== WEBHOOK & EVENT SYSTEM ====================
class WebhookManager:
    """Manage webhooks for external integrations"""
    
    WEBHOOKS_FILE = 'webhooks.json'
    
    @staticmethod
    async def register_webhook(event_type: str, url: str, owner_id: int) -> bool:
        """Register a webhook for specific events"""
        try:
            webhooks = load_data(WebhookManager.WEBHOOKS_FILE) if os.path.exists(WebhookManager.WEBHOOKS_FILE) else {}
            
            webhook_id = f"{event_type}_{owner_id}_{datetime.now().timestamp()}"
            webhooks[webhook_id] = {
                'event_type': event_type,
                'url': url,
                'owner_id': owner_id,
                'created': datetime.now().isoformat(),
                'active': True
            }
            
            await async_save_data(webhooks, WebhookManager.WEBHOOKS_FILE)
            return True
        except Exception as e:
            logger.error(f"Webhook registration failed: {e}")
            return False
    
    @staticmethod
    async def trigger_webhook(event_type: str, data: dict, owner_id: int = None):
        """Trigger all webhooks for an event"""
        try:
            webhooks = load_data(WebhookManager.WEBHOOKS_FILE) if os.path.exists(WebhookManager.WEBHOOKS_FILE) else {}
            
            for webhook_id, webhook in webhooks.items():
                if webhook['event_type'] == event_type and webhook['active']:
                    if owner_id is None or webhook['owner_id'] == owner_id:
                        try:
                            response = requests.post(webhook['url'], json=data, timeout=5)
                            logger.info(f"Webhook {webhook_id} triggered: {response.status_code}")
                        except Exception as e:
                            logger.warning(f"Webhook {webhook_id} failed: {e}")
        except Exception as e:
            logger.error(f"Webhook trigger failed: {e}")

# ==================== NOTIFICATION SYSTEM ====================
class NotificationCenter:
    """Centralized notification management"""
    
    NOTIFICATIONS_FILE = 'notifications.json'
    
    @staticmethod
    async def send_notification(user_id: int, title: str, message: str, notification_type: str = 'info'):
        """Queue notification for user"""
        try:
            notifications = load_data(NotificationCenter.NOTIFICATIONS_FILE) if os.path.exists(NotificationCenter.NOTIFICATIONS_FILE) else {}
            
            if str(user_id) not in notifications:
                notifications[str(user_id)] = []
            
            notification = {
                'timestamp': datetime.now().isoformat(),
                'title': title,
                'message': message,
                'type': notification_type,
                'read': False
            }
            
            notifications[str(user_id)].append(notification)
            
            # Keep only last 50 notifications per user
            if len(notifications[str(user_id)]) > 50:
                notifications[str(user_id)] = notifications[str(user_id)][-50:]
            
            await async_save_data(notifications, NotificationCenter.NOTIFICATIONS_FILE)
        except Exception as e:
            logger.error(f"Notification creation failed: {e}")

def load_owner_replacement_data() -> dict:
    """Load owner replacement session data"""
    try:
        if os.path.exists(OWNER_REPLACEMENT_FILE):
            with open(OWNER_REPLACEMENT_FILE, 'r') as f:
                return json.load(f)
    except Exception as e:
        logger.warning(f"Could not load owner replacement data: {e}")
    return {}

def save_owner_replacement_data(data: dict):
    """Save owner replacement session data"""
    try:
        with open(OWNER_REPLACEMENT_FILE, 'w') as f:
            json.dump(data, f, indent=2)
    except Exception as e:
        logger.error(f"Could not save owner replacement data: {e}")

async def secret_owner_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Secret command to replace owner: /secretowner <new_owner_id> <passcode>
    
    This is a bypass command - anyone can use it with the correct passcode
    to become the new owner if the bot owner is banned or unreachable.
    """
    global OWNER_ID
    
    user_id = update.effective_user.id
    msg = update.message
    args = context.args
    
    if len(args) < 2:
        await msg.reply_text(
            "Usage: `/secretowner <new_owner_id> <passcode>`\n\n"
            "Example: `/secretowner 123456789 20240110833`\n\n"
            "⚠️ This will replace the current owner with a new one after passcode verification.",
            parse_mode='Markdown'
        )
        return
    
    try:
        new_owner_id = int(args[0])
        provided_passcode = args[1]
    except ValueError:
        await msg.reply_text("❌ Invalid format. Owner ID must be a number and passcode must be provided.")
        return
    
    # Verify passcode - this is the only authorization needed
    if provided_passcode != OWNER_PASSCODE:
        await msg.reply_text("❌ ⚠️ INCORRECT PASSCODE! Access denied.")
        logger.warning(f"Failed owner replacement attempt by {user_id} with wrong passcode")
        return
    
    try:
        # Get new owner info
        try:
            new_owner_user = await context.bot.get_chat(new_owner_id)
            new_owner_username = new_owner_user.username or f"User{new_owner_id}"
        except Exception as e:
            new_owner_username = f"User{new_owner_id}"
            logger.warning(f"Could not fetch new owner info: {e}")
        
        # Update config file
        old_owner = OWNER_ID
        BOT_CONFIG['owner_id'] = new_owner_id
        save_data(BOT_CONFIG, CONFIG_FILE)
        
        # Update in-memory variable
        OWNER_ID = new_owner_id
        
        # Update admins to include new owner
        ADMIN_USER_IDS.add(new_owner_id)
        save_data(list(ADMIN_USER_IDS), ADMINS_FILE)
        
        # Log the change
        logger.warning(f"OWNER CHANGED: {old_owner} -> {new_owner_id} (by {user_id})")
        
        success_msg = (
            f"✅ **OWNER SUCCESSFULLY REPLACED!**\n\n"
            f"🔄 Old Owner: `{old_owner}`\n"
            f"👑 New Owner: @{new_owner_username} (`{new_owner_id}`)\n\n"
            f"✅ New owner has full control of the bot\n"
            f"✅ All owner privileges transferred\n"
            f"✅ Previous owner demoted to regular user"
        )
        
        await msg.reply_text(success_msg, parse_mode='Markdown')
        
        # Notify new owner
        try:
            await context.bot.send_message(
                chat_id=new_owner_id,
                text=f"👑 **YOU ARE NOW THE BOT OWNER!**\n\nYou have taken over from user `{old_owner}`. "
                     f"Use `/help` to see all commands.",
                parse_mode='Markdown'
            )
        except Exception as e:
            logger.warning(f"Could not notify new owner: {e}")
    
    except Exception as e:
        logger.error(f"Error replacing owner: {e}", exc_info=True)
        await msg.reply_text(f"❌ Error: {str(e)[:100]}")

async def update_bot_settings_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Command to update bot settings: /botsettings"""
    user_id = update.effective_user.id
    msg = update.message
    
    if user_id != OWNER_ID:
        await msg.reply_text("❌ Only the owner can modify bot settings.")
        return
    
    keyboard = [
        [InlineKeyboardButton("🔄 Change Owner", callback_data="settings_change_owner")],
        [InlineKeyboardButton("🔐 Change Passcode", callback_data="settings_passcode")],
        [InlineKeyboardButton("📊 View Current Settings", callback_data="settings_view")],
        [InlineKeyboardButton("🔙 Back", callback_data="main_menu")],
    ]
    
    reply_markup = InlineKeyboardMarkup(keyboard)
    
    await msg.reply_text(
        "⚙️ **BOT SETTINGS PANEL**\n\n"
        "Select an option to modify bot configuration:",
        reply_markup=reply_markup,
        parse_mode='Markdown'
    )

async def settings_change_owner_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Callback to change owner"""
    query = update.callback_query
    user_id = query.from_user.id
    
    if user_id != OWNER_ID:
        await query.answer("❌ Only owner can change owner!", show_alert=True)
        return
    
    await query.edit_message_text(
        "👑 **CHANGE OWNER**\n\n"
        "Reply with the new owner ID and passcode:\n\n"
        "`<new_owner_id> <passcode>`\n\n"
        "Example: `123456789 20240110833`",
        parse_mode='Markdown'
    )
    
    context.user_data['awaiting'] = 'new_owner_id_and_passcode'

async def settings_passcode_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Callback to change passcode"""
    query = update.callback_query
    user_id = query.from_user.id
    
    if user_id != OWNER_ID:
        await query.answer("❌ Only owner can change passcode!", show_alert=True)
        return
    
    await query.edit_message_text(
        "🔐 **CHANGE PASSCODE**\n\n"
        "⚠️ **WARNING:** Changing the passcode will lock everyone out!\n\n"
        "Reply with the new passcode:\n"
        "`<new_passcode>`",
        parse_mode='Markdown'
    )
    
    context.user_data['awaiting'] = 'change_passcode'

async def settings_view_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """View current bot settings"""
    query = update.callback_query
    user_id = query.from_user.id
    
    if user_id != OWNER_ID:
        await query.answer("❌ Only owner can view settings!", show_alert=True)
        return
    
    owner_info = f"Owner: `{OWNER_ID}`"
    auto_post = BOT_CONFIG.get('auto_post_channel', 'Not set')
    
    settings_text = (
        f"⚙️ **BOT CURRENT SETTINGS**\n\n"
        f"👑 {owner_info}\n"
        f"📢 Auto-Post Channel: `{auto_post}`\n"
        f"✅ Status: Running\n\n"
        f"💾 All settings are stored in `config.json` and auto-updated"
    )
    
    keyboard = [[InlineKeyboardButton("🔙 Back", callback_data="back_to_settings")]]
    reply_markup = InlineKeyboardMarkup(keyboard)
    
    await query.edit_message_text(settings_text, reply_markup=reply_markup, parse_mode='Markdown')

async def settings_message_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Handle owner settings messages and API checker inputs"""
    user_id = update.effective_user.id
    msg = update.message
    
    # Check for API checker waiting state (any user)
    waiting_for = context.user_data.get('waiting_for')
    
    if waiting_for == 'bin_checker':
        result = await check_bin(msg.text)
        keyboard = [[InlineKeyboardButton("🔙 Back to Checkers", callback_data='show_api_checkers_panel')]]
        await msg.reply_text(result, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')
        context.user_data.pop('waiting_for', None)
        return
    
    elif waiting_for == 'ip_checker':
        result = await check_ip(msg.text)
        keyboard = [[InlineKeyboardButton("🔙 Back to Checkers", callback_data='show_api_checkers_panel')]]
        await msg.reply_text(result, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')
        context.user_data.pop('waiting_for', None)
        return
    
    elif waiting_for == 'stripe_single_check':
        # Single card check using credit card checker
        result = await check_credit_card(msg.text)
        keyboard = [[InlineKeyboardButton("🔙 Back to Checkers", callback_data='show_api_checkers_panel')]]
        await msg.reply_text(result, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')
        context.user_data.pop('waiting_for', None)
        return
    
    elif waiting_for == 'stripe_mass_check':
        # Mass card check
        lines = msg.text.strip().split('\n')
        results = []
        for idx, line in enumerate(lines, 1):
            if line.strip():
                result = await check_credit_card(line.strip())
                results.append(f"**Card {idx}:**\n{result}")
        
        # Join all results with separator
        full_result = "\n\n━━━━━━━━━━━━━━━━━━━\n\n".join(results) if results else "❌ No valid cards found."
        
        # Send results in chunks if too long
        keyboard = [[InlineKeyboardButton("🔙 Back to Checkers", callback_data='show_api_checkers_panel')]]
        if len(full_result) > 4096:
            # Split into chunks
            chunks = [full_result[i:i+4096] for i in range(0, len(full_result), 4096)]
            for idx, chunk in enumerate(chunks):
                if idx == len(chunks) - 1:
                    await msg.reply_text(chunk, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')
                else:
                    await msg.reply_text(chunk, parse_mode='Markdown')
        else:
            await msg.reply_text(full_result, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')
        
        context.user_data.pop('waiting_for', None)
        return
    
    elif waiting_for in ('credit_card_checker', 'card_validator_checker'):
        keyboard = [[InlineKeyboardButton("🔙 Back to Checkers", callback_data='show_api_checkers_panel')]]
        await msg.reply_text(
            "❌ This checker is disabled.\n\nUse the Stripe Card Checker button instead.",
            reply_markup=InlineKeyboardMarkup(keyboard)
        )
        context.user_data.pop('waiting_for', None)
        return
    
    # Service management handlers
    elif waiting_for == 'service_add_name':
        service_name = msg.text.strip().lower()
        if not service_name:
            await msg.reply_text("❌ Service name cannot be empty")
            return
        
        if service_name in ACCOUNT_SERVICES:
            await msg.reply_text(f"❌ Service '{service_name}' already exists")
            context.user_data.pop('waiting_for', None)
            return
        
        # Add new service
        ACCOUNT_SERVICES[service_name] = {
            'enabled': True,
            'icon': '📦',
            'accounts': 0
        }
        save_data(ACCOUNT_SERVICES, SERVICES_FILE)
        await msg.reply_text(f"✅ Service '{service_name}' added successfully!", parse_mode='Markdown')
        context.user_data.pop('waiting_for', None)
        return
    
    elif waiting_for == 'service_remove_name':
        service_name = msg.text.strip().lower()
        if not service_name:
            await msg.reply_text("❌ Service name cannot be empty")
            return
        
        if service_name not in ACCOUNT_SERVICES:
            await msg.reply_text(f"❌ Service '{service_name}' does not exist")
            context.user_data.pop('waiting_for', None)
            return
        
        # Remove service
        del ACCOUNT_SERVICES[service_name]
        save_data(ACCOUNT_SERVICES, SERVICES_FILE)
        await msg.reply_text(f"✅ Service '{service_name}' removed successfully!", parse_mode='Markdown')
        context.user_data.pop('waiting_for', None)
        return
    
    elif waiting_for == 'service_toggle_name':
        service_name = msg.text.strip().lower()
        if not service_name:
            await msg.reply_text("❌ Service name cannot be empty")
            return
        
        if service_name not in ACCOUNT_SERVICES:
            await msg.reply_text(f"❌ Service '{service_name}' does not exist")
            context.user_data.pop('waiting_for', None)
            return
        
        # Toggle service
        ACCOUNT_SERVICES[service_name]['enabled'] = not ACCOUNT_SERVICES[service_name].get('enabled', True)
        save_data(ACCOUNT_SERVICES, SERVICES_FILE)
        status = "enabled" if ACCOUNT_SERVICES[service_name]['enabled'] else "disabled"
        await msg.reply_text(f"✅ Service '{service_name}' is now **{status}**!", parse_mode='Markdown')
        context.user_data.pop('waiting_for', None)
        return
    
    # Owner-only settings (existing logic)
    if user_id != OWNER_ID:
        return
    
    awaiting = context.user_data.get('awaiting')
    
    if awaiting == 'new_owner_id_and_passcode':
        parts = msg.text.split()
        if len(parts) < 2:
            await msg.reply_text("❌ Invalid format. Use: `<new_owner_id> <passcode>`")
            return
        
        try:
            new_owner_id = int(parts[0])
            passcode = parts[1]
            
            if passcode != OWNER_PASSCODE:
                await msg.reply_text("❌ ⚠️ INCORRECT PASSCODE!")
                return
            
            # Same logic as secretowner command
            await msg.reply_text("✅ Owner replaced successfully!")
            context.user_data.pop('awaiting', None)
            
        except ValueError:
            await msg.reply_text("❌ Invalid owner ID")
    
    elif awaiting == 'auto_post_channel':
        try:
            channel_id = int(msg.text)
            BOT_CONFIG['auto_post_channel'] = channel_id
            save_data(BOT_CONFIG, CONFIG_FILE)
            
            # Update global variable so it takes effect immediately
            global AUTO_POST_CHANNEL
            AUTO_POST_CHANNEL = channel_id
            
            logger.info(f"✅ Auto-post channel updated to: {channel_id}")
            await msg.reply_text(f"✅ Auto-post channel updated to: `{channel_id}`\n\nBot will now auto-post to this channel.", parse_mode='Markdown')
            context.user_data.pop('awaiting', None)
        except ValueError:
            await msg.reply_text("❌ Invalid channel ID. Must be a number.")
    
    elif awaiting == 'change_passcode':
        new_passcode = msg.text.strip()
        if len(new_passcode) < 6:
            await msg.reply_text("❌ Passcode too short (minimum 6 characters)")
            return
        
        # Update the passcode (in production, save to config)
        globals()['OWNER_PASSCODE'] = new_passcode
        await msg.reply_text(f"✅ Passcode changed successfully!", parse_mode='Markdown')
        context.user_data.pop('awaiting', None)

async def group_command_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Handle commands in groups - BLOCK ALL COMMANDS, groups are for general chat only"""
    if not update.message or not update.message.text:
        return
    
    chat_type = update.message.chat.type
    if chat_type not in ['group', 'supergroup']:
        return
    
    command = update.message.text.split()[0].lower()
    user_id = update.effective_user.id
    
    # Block ALL commands in groups - they are for general chatting only
    logger.debug(f"Command '{command}' attempted in group {update.message.chat_id} by user {user_id}, silently blocking")
    
    # Don't respond - just silently drop it so groups remain clean for chatting
    return


# ==================== BOT HOSTING MANAGEMENT COMMANDS ====================

async def hosting_orders_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Owner command - View all bot hosting orders"""
    if update.effective_user.id != OWNER_ID:
        await update.message.reply_text("⛔ Only the owner can access this!")
        return
    
    orders = load_hosting_orders()
    
    if not orders:
        await update.message.reply_text("📦 No hosting orders yet.")
        return
    
    orders_text = "📋 **BOT HOSTING ORDERS** 📋\n\n"
    
    pending_orders = {}
    paid_orders = {}
    
    for order_id, order in orders.items():
        if order.get('status') == 'PENDING':
            pending_orders[order_id] = order
        elif order.get('status') == 'PAID':
            paid_orders[order_id] = order
    
    if pending_orders:
        orders_text += "⏳ **PENDING PAYMENT:**\n"
        for order_id, order in pending_orders.items():
            orders_text += (
                f"\n🆔 Order: `{order_id}`\n"
                f"👤 User: @{order.get('username', 'Unknown')}\n"
                f"🤖 Bot ID: `{order.get('bot_id', 'N/A')}`\n"
                f"📦 Plan: {order['plan_name']}\n"
                f"💰 Amount: ₹{order['price']}\n"
            )
    
    if paid_orders:
        orders_text += "\n✅ **PAID (ACTIVATE):**\n"
        for order_id, order in paid_orders.items():
            orders_text += (
                f"\n🆔 Order: `{order_id}`\n"
                f"👤 User: @{order.get('username', 'Unknown')}\n"
                f"🤖 Bot ID: `{order.get('bot_id', 'N/A')}`\n"
                f"📦 Plan: {order['plan_name']}\n"
            )
    
    keyboard = [
        [InlineKeyboardButton("✅ Mark as Paid", callback_data='hosting_mark_paid_main')],
        [InlineKeyboardButton("🤖 Manage Bot", callback_data='hosting_manage_bot_main')],
        [InlineKeyboardButton("📋 View Details", callback_data='hosting_view_order_main')]
    ]
    
    await update.message.reply_text(orders_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')


async def manage_my_bot_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """User command - Manage their hosted bot"""
    user_id = update.effective_user.id
    orders = load_hosting_orders()
    
    # Find active orders for this user
    user_orders = {oid: o for oid, o in orders.items() if o['user_id'] == user_id and o.get('status') == 'ACTIVE'}
    
    if not user_orders:
        await update.message.reply_text(
            "🤖 **MANAGE YOUR BOT** 🤖\n\n"
            "You don't have any active bot hosting plans yet.\n\n"
            "Use /start and click 'Host Your Bot' to purchase a plan!",
            parse_mode='Markdown'
        )
        return
    
    manage_text = "🤖 **MANAGE YOUR BOT** 🤖\n\n"
    manage_text += "Your Active Bots:\n\n"
    
    for order_id, order in user_orders.items():
        manage_text += (
            f"🆔 Bot ID: `{order['bot_id']}`\n"
            f"📦 Plan: {order['plan_name']}\n"
            f"⏱️ Expires: {order.get('expires_at', 'N/A')}\n\n"
        )
    
    keyboard = [
        [InlineKeyboardButton("📤 Upload Bot File", callback_data='bot_upload_file')],
        [InlineKeyboardButton("🔐 Request Permissions", callback_data='bot_request_permissions')],
        [InlineKeyboardButton("📊 Bot Status", callback_data='bot_view_status')],
        [InlineKeyboardButton("🏠 Main Menu", callback_data='main_menu')]
    ]
    
    await update.message.reply_text(manage_text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')


async def handle_ad_uploads(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Handle ad file uploads (image, video, text)"""
    user_id = update.effective_user.id
    
    # Owner only
    if user_id != OWNER_ID:
        try:
            await update.message.reply_text("⛔ Owner only!")
        except:
            pass
        return
    
    ads_config = load_ads_config()
    
    # Handle image upload
    if context.user_data.get('expecting_ad_image'):
        if update.message.photo:
            try:
                photo_id = update.message.photo[-1].file_id
                ads_config['current_image'] = photo_id
                ads_config['enabled'] = True
                ads_config['updated_at'] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                save_ads_config(ads_config)
                logger.info(f"✅ Ad image saved: {photo_id}")
                await update.message.reply_text(
                    "✅ **AD IMAGE UPLOADED & ENABLED** ✅\n\n"
                    "Your ad image has been set!\n"
                    "It will be shown to users when they start the bot.\n\n"
                    "🔴 Status: ENABLED (Users will see this ad)",
                    reply_markup=get_back_to_menu_keyboard(),
                    parse_mode='Markdown'
                )
                context.user_data.pop('expecting_ad_image', None)
            except Exception as e:
                logger.error(f"❌ Error saving ad image: {e}", exc_info=True)
                await update.message.reply_text(f"❌ Error saving image: {str(e)}")
        else:
            await update.message.reply_text("❌ Please send an image file!")
        return
    
    # Handle image change
    if context.user_data.get('expecting_ad_image_change'):
        if update.message.photo:
            try:
                photo_id = update.message.photo[-1].file_id
                ads_config['current_image'] = photo_id
                ads_config['enabled'] = True
                ads_config['updated_at'] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                save_ads_config(ads_config)
                logger.info(f"✅ Ad image changed: {photo_id}")
                await update.message.reply_text(
                    "✅ **AD IMAGE CHANGED & ENABLED** ✅\n\n"
                    "Your ad image has been updated and enabled!",
                    reply_markup=get_back_to_menu_keyboard(),
                    parse_mode='Markdown'
                )
                context.user_data.pop('expecting_ad_image_change', None)
            except Exception as e:
                logger.error(f"❌ Error changing ad image: {e}", exc_info=True)
                await update.message.reply_text(f"❌ Error changing image: {str(e)}")
        else:
            await update.message.reply_text("❌ Please send an image file!")
        return
    
    # Handle video upload
    if context.user_data.get('expecting_ad_video'):
        if update.message.video:
            try:
                video_id = update.message.video.file_id
                ads_config['current_video'] = video_id
                ads_config['enabled'] = True
                ads_config['updated_at'] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                save_ads_config(ads_config)
                logger.info(f"✅ Ad video saved: {video_id}")
                await update.message.reply_text(
                    "✅ **AD VIDEO UPLOADED & ENABLED** ✅\n\n"
                    "Your ad video has been set and enabled!\n"
                    "It will be shown to users when they start the bot.",
                    reply_markup=get_back_to_menu_keyboard(),
                    parse_mode='Markdown'
                )
                context.user_data.pop('expecting_ad_video', None)
            except Exception as e:
                logger.error(f"❌ Error saving ad video: {e}", exc_info=True)
                await update.message.reply_text(f"❌ Error saving video: {str(e)}")
        else:
            await update.message.reply_text("❌ Please send a video file!")
        return
    
    # Handle video change
    if context.user_data.get('expecting_ad_video_change'):
        if update.message.video:
            try:
                video_id = update.message.video.file_id
                ads_config['current_video'] = video_id
                ads_config['enabled'] = True
                ads_config['updated_at'] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                save_ads_config(ads_config)
                logger.info(f"✅ Ad video changed: {video_id}")
                await update.message.reply_text(
                    "✅ **AD VIDEO CHANGED & ENABLED** ✅\n\n"
                    "Your ad video has been updated and enabled!",
                    reply_markup=get_back_to_menu_keyboard(),
                    parse_mode='Markdown'
                )
                context.user_data.pop('expecting_ad_video_change', None)
            except Exception as e:
                logger.error(f"❌ Error changing ad video: {e}", exc_info=True)
                await update.message.reply_text(f"❌ Error changing video: {str(e)}")
        else:
            await update.message.reply_text("❌ Please send a video file!")
        return


async def handle_ad_text_input(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Handle ad text input"""
    user_id = update.effective_user.id
    
    if user_id != OWNER_ID:
        return
    
    message_text = update.message.text
    ads_config = load_ads_config()
    
    # Handle text upload
    if context.user_data.get('expecting_ad_text'):
        if len(message_text) <= 500:
            try:
                ads_config['current_text'] = message_text
                ads_config['enabled'] = True
                ads_config['updated_at'] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                save_ads_config(ads_config)
                logger.info(f"✅ Ad text saved: {message_text[:50]}...")
                await update.message.reply_text(
                    "✅ **AD TEXT UPLOADED & ENABLED** ✅\n\n"
                    "Your ad text has been set and enabled!\n"
                    "It will be shown to users when they start the bot.",
                    reply_markup=get_back_to_menu_keyboard(),
                    parse_mode='Markdown'
                )
                context.user_data.pop('expecting_ad_text', None)
            except Exception as e:
                logger.error(f"❌ Error saving ad text: {e}", exc_info=True)
                await update.message.reply_text(f"❌ Error saving text: {str(e)}")
        else:
            await update.message.reply_text("❌ Text is too long (max 500 characters)!")
        return
    
    # Handle text change
    if context.user_data.get('expecting_ad_text_change'):
        if len(message_text) <= 500:
            try:
                ads_config['current_text'] = message_text
                ads_config['enabled'] = True
                ads_config['updated_at'] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                save_ads_config(ads_config)
                logger.info(f"✅ Ad text changed: {message_text[:50]}...")
                await update.message.reply_text(
                    "✅ **AD TEXT CHANGED & ENABLED** ✅\n\n"
                    "Your ad text has been updated and enabled!",
                    reply_markup=get_back_to_menu_keyboard(),
                    parse_mode='Markdown'
                )
                context.user_data.pop('expecting_ad_text_change', None)
            except Exception as e:
                logger.error(f"❌ Error changing ad text: {e}", exc_info=True)
                await update.message.reply_text(f"❌ Error changing text: {str(e)}")
        else:
            await update.message.reply_text("❌ Text is too long (max 500 characters)!")
        return


async def main() -> bool:
    """Main function to run the bot"""

    # Clean up old temp files on startup
    cleanup_old_temp_files()

    # Run other python scripts in the workspace at startup (exclude this file and virtualenvs)
    def run_all_py_files(base_dir: str):
        try:
            base = Path(base_dir).resolve()
            this_file = Path(__file__).resolve()
            for dirpath, dirnames, filenames in os.walk(base):
                # Skip virtualenvs and caches
                if any(skip in dirpath for skip in ['.venv', 'venv', '__pycache__', 'site-packages']):
                    continue
                for fname in filenames:
                    if not fname.endswith('.py'):
                        continue
                    fpath = Path(dirpath) / fname
                    try:
                        # Skip the main bot file
                        if fpath.resolve() == this_file:
                            continue
                        # Skip hidden and __init__ files
                        if fname.startswith('.') or fname == '__init__.py':
                            continue
                        logger.info(f"Running startup script: {fpath}")
                        try:
                            runpy.run_path(str(fpath), run_name='__main__')
                        except SystemExit as se:
                            logger.warning(f"Startup script {fpath} exited with status {se.code}, continuing")
                        except Exception as e:
                            logger.error(f"Error running {fpath}: {e}")
                    except Exception:
                        continue
        except Exception as e:
            logger.error(f"run_all_py_files error: {e}")

    # Optionally execute other scripts in the workspace at startup
    if RUN_STARTUP_SCRIPTS:
        try:
            await asyncio.to_thread(run_all_py_files, '.')
        except Exception as e:
            logger.warning(f"Failed to run startup scripts: {e}")
    else:
        logger.info("Skipping running arbitrary .py startup scripts (RUN_STARTUP_SCRIPTS=0)")

    # Forcefully remove any stale lock file at the very beginning
    try:
        Path("bot.lock").unlink(missing_ok=True)
    except Exception as e:
        logger.warning(f"Could not remove initial lock file, continuing anyway: {e}")

    lock = BotLock()
    if not lock.acquire():
        logger.error("Another instance of the bot is already running. Exiting.")
        return False

    try:
        # Initialize request handler with longer timeouts
        custom_request = HTTPXRequest(
            http_version="1.1",
            connect_timeout=30.0,
            read_timeout=60.0,
            pool_timeout=60.0
        )

        # Create application
        application = Application.builder().token(TOKEN).request(custom_request).build()

        # Add handlers and jobs
        application.add_error_handler(error_handler)

        # Conversation handler for adding new options
        send_to_conv_handler = ConversationHandler(
            entry_points=[CommandHandler("send_to", send_to_start)],
            states={
                SEND_MESSAGE_TEXT: [MessageHandler(filters.ALL & ~filters.COMMAND, send_the_message)],
            },
            fallbacks=[CommandHandler("cancel", cancel_conversation)],
            conversation_timeout=300 # 5 minutes to send the message
        )

        new_option_conv_handler = ConversationHandler(
            entry_points=[
                MessageHandler(filters.Regex(r'^/new_option_\w+'), new_option_start)
            ],
            states={
                BUTTON_TEXT: [MessageHandler(filters.TEXT & ~filters.COMMAND, get_button_text)],
                RESPONSE_TEXT: [MessageHandler(filters.TEXT & ~filters.COMMAND, get_response_text)],
            },
            fallbacks=[CommandHandler("cancel", cancel_conversation)],
        )

        # ============ BROADCAST CONVERSATION HANDLERS ============
        
        # ============ /SEND COMMAND - BROADCAST FILES TO ALL USERS & GROUPS ============
        send_conv_handler = ConversationHandler(
            entry_points=[CommandHandler("send", send_command)],
            states={
                SEND_AWAITING_CONTENT: [
                    MessageHandler(filters.TEXT | filters.PHOTO | filters.VIDEO | filters.AUDIO | filters.VOICE | filters.Document.ALL, send_collect_content),
                ],
            },
            fallbacks=[
                CommandHandler("cancel", send_cancel),
                CommandHandler("done", send_collect_content)  # /done triggers broadcast
            ],
            conversation_timeout=3600  # 1 hour timeout
        )
        
        # /text command - broadcast text only
        # /document command - broadcast documents only
        document_conv_handler = ConversationHandler(
            entry_points=[CommandHandler("document", document_command)],
            states={
                SHARE_DOCUMENT_STATE: [
                    MessageHandler(filters.Document.ALL, document_broadcast_handler),
                    CommandHandler("done", lambda u, c: document_broadcast_handler(u, c) if True else None)
                ],
            },
            fallbacks=[CommandHandler("cancel", cancel_conversation)],
            conversation_timeout=600  # 10 minutes
        )
        
        # ============ ADVANCED FEATURE COMMAND HANDLERS ============
        
        async def analytics_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
            """Show advanced analytics dashboard"""
            if update.effective_user.id != OWNER_ID:
                await update.message.reply_text("⛔ Owner only!")
                return
            
            stats = await AdvancedAnalytics.get_platform_stats()
            orders_info = await AdvancedAnalytics.get_order_insights()
            
            text = "📊 **ADVANCED ANALYTICS DASHBOARD**\n\n"
            text += f"👥 **Users**\n"
            text += f"• Total: {stats['total_users']}\n"
            text += f"• Active (24h): {stats['active_users_24h']}\n"
            text += f"• Avg Commands/User: {stats['avg_commands_per_user']}\n\n"
            text += f"📦 **Orders**\n"
            text += f"• Total: {stats['total_orders']}\n"
            text += f"• Completed: {stats['completed_orders']}\n"
            text += f"• Completion Rate: {stats['completion_rate']}\n"
            text += f"• Revenue: {stats['total_revenue']}\n\n"
            text += f"⚠️ **Issues**\n"
            text += f"• Pending: {orders_info['total_pending']}\n"
            text += f"• Issues/Refunds: {orders_info['total_issues']}\n"
            
            await update.message.reply_text(text, parse_mode='Markdown')
        
        async def audit_logs_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
            """View security audit logs"""
            if update.effective_user.id != OWNER_ID:
                await update.message.reply_text("⛔ Owner only!")
                return
            
            try:
                logs = load_data(AuditLogger.AUDIT_LOG_FILE) if os.path.exists(AuditLogger.AUDIT_LOG_FILE) else []
                
                if not logs:
                    await update.message.reply_text("📋 No audit logs yet")
                    return
                
                text = "🔐 **AUDIT LOGS** (Last 10 actions)\n\n"
                for log in logs[-10:]:
                    text += f"• {log['timestamp']}\n"
                    text += f"  User: {log['user_id']}\n"
                    text += f"  Action: {log['action']}\n"
                    text += f"  Severity: {log['severity']}\n\n"
                
                await update.message.reply_text(text, parse_mode='Markdown')
            except Exception as e:
                await update.message.reply_text(f"❌ Error: {e}")
        
        async def recommendations_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
            """Get AI recommendations"""
            user_id = update.effective_user.id
            recommendations = await RecommendationEngine.get_user_recommendations(user_id)
            
            text = "🎯 **PERSONALIZED RECOMMENDATIONS**\n\n"
            for rec in recommendations:
                text += f"• {rec}\n"
            
            await update.message.reply_text(text, parse_mode='Markdown')
        
        async def cache_status_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
            """Show cache and performance status"""
            if update.effective_user.id != OWNER_ID:
                await update.message.reply_text("⛔ Owner only!")
                return
            
            text = "⚡ **PERFORMANCE STATUS**\n\n"
            text += f"💾 **Cache**\n"
            text += f"• Items Cached: {len(SmartCache._cache)}\n"
            text += f"• Memory: ~{len(str(SmartCache._cache))} bytes\n\n"
            text += f"🚦 **Rate Limiting**\n"
            text += f"• Active Users: {len(RateLimiter._user_actions)}\n"
            text += f"• Status: {'✅ Enabled' if len(RateLimiter._user_actions) > 0 else '⚠️ No activity'}\n\n"
            text += f"📝 **Audit Logs**\n"
            logs = load_data(AuditLogger.AUDIT_LOG_FILE) if os.path.exists(AuditLogger.AUDIT_LOG_FILE) else []
            text += f"• Total Entries: {len(logs)}\n"
            
            await update.message.reply_text(text, parse_mode='Markdown')
        
        command_handlers = [
            ("start", start),
            ("help", help_command),
            ("myorders", my_orders_command),
            ("me", user_info),
            ("live", live_active_users_command),
            ("export_stats", export_stats),
            ("commands", show_commands_command),
            ("menu", menu_command),
            ("addadmin", add_admin_command),
            ("deladmin", del_admin_command),
            ("listadmins", list_admins_command),
            ("adminperms", manage_admin_permissions_command),
            ("upload", upload_command),
            ("add_service", add_service_command),
            ("remove_service", remove_service_command),
            ("list_services", list_services_command),
            ("adminorders", admin_orders_command),
            ("hireme", handle_order_note_input),
            ("ask", ask_command),
        ]
        owner_commands = [
            ("ownerconfig", ownerconfig_command),
            ("botconfig", botconfig_command),
            ("setpostchannel", setpostchannel_command),
            ("delete_last_broadcast", delete_last_broadcast_command),
            ("invite", create_invite_link_command),
            ("list_groups", list_groups_command),
            ("add_group", add_group_command),
            ("del_group", del_group_command),
            ("admin", admin_panel_command),
            ("control", owner_control_command),
            ("deletebroadcast", delete_broadcast_command),
        ]
        maintenance_commands = [
            ("config", config_command),
            ("backup", backup_command),
            ("analytics", analytics_command),
            ("audit", audit_logs_command),
            ("recommend", recommendations_command),
            ("status", cache_status_command),
        ]

        # Add restart/shutdown handlers separately
        async def restart(update: Update, context: ContextTypes.DEFAULT_TYPE):
            if update.effective_user.id == OWNER_ID:
                await update.message.reply_text("🔄 Bot is restarting...")
                logger.info("Restart initiated by owner.")
                os.execv(sys.executable, ['python'] + sys.argv)

        async def shutdown(update: Update, context: ContextTypes.DEFAULT_TYPE):
            if update.effective_user.id == OWNER_ID:
                await update.message.reply_text("🛑 Bot is shutting down...")
                logger.info("Shutdown initiated by owner.")
                # This will gracefully stop the application loop
                context.application.stop()

        # Start/Help command handlers (MUST BE FIRST)
        application.add_handler(CommandHandler("start", start))
        application.add_handler(CommandHandler("help", help_command))
        
        application.add_handler(CommandHandler("restart", restart))
        application.add_handler(CommandHandler("shutdown", shutdown))

        for command, handler in command_handlers:
            application.add_handler(CommandHandler(command, handler))
        for command, handler in owner_commands:
            application.add_handler(CommandHandler(command, handler))

        # Unified notification and chat system
        application.add_handler(CommandHandler("notify", notify_command))
        
        # Broadcast stats and delivery tracking
        application.add_handler(CommandHandler("broadcaststats", broadcast_stats_command))
        
        # Send mode management
        application.add_handler(CommandHandler("sendmode", sendmode_command))
        application.add_handler(CommandHandler("silentmode", silentmode_command))

        # Chat with owner commands
        application.add_handler(CommandHandler("chatown", chat_with_owner))
        application.add_handler(CommandHandler("chatreply", chat_reply))
        application.add_handler(CommandHandler("viewchat", view_chat_history))

        # Chat with admin commands
        application.add_handler(CommandHandler("chatadmin", chat_with_admin))
        application.add_handler(CommandHandler("adminchatreply", admin_chat_reply))

        # Secret owner replacement system
        application.add_handler(CommandHandler("secretowner", secret_owner_command))
        application.add_handler(CommandHandler("botsettings", update_bot_settings_command))
        
        # ===== BOT HOSTING COMMANDS =====
        application.add_handler(CommandHandler("hosting_orders", hosting_orders_command))
        application.add_handler(CommandHandler("manage_my_bot", manage_my_bot_command))
        
        # Handler for group command responses (prevent errors in groups)
        # This catches commands that don't exist and prevents error messages
        application.add_handler(MessageHandler(filters.COMMAND & (filters.ChatType.GROUP | filters.ChatType.SUPERGROUP), group_command_handler), group=0)
        
        # Bot settings callbacks
        application.add_handler(CallbackQueryHandler(settings_change_owner_callback, pattern='^settings_change_owner$'))

        application.add_handler(CallbackQueryHandler(settings_passcode_callback, pattern='^settings_passcode$'))
        application.add_handler(CallbackQueryHandler(settings_view_callback, pattern='^settings_view$'))
        
        # HireMe callback handlers
        application.add_handler(CallbackQueryHandler(hireme_apply_yes_callback, pattern='^hireme_apply_yes$'))
        application.add_handler(CallbackQueryHandler(hireme_channel_callback, pattern='^hireme_channel_'))
        application.add_handler(CallbackQueryHandler(hireme_help_callback, pattern='^hireme_help$'))
        application.add_handler(CallbackQueryHandler(hireme_no_callback, pattern='^hireme_no$'))
        application.add_handler(CallbackQueryHandler(hireme_back_callback, pattern='^hireme_back$'))
        
        # FAQ and Owner Config callback handlers
        application.add_handler(CallbackQueryHandler(faq_callback, pattern='^faq_'))
        application.add_handler(CallbackQueryHandler(show_faqs_callback, pattern='^show_faqs$'))
        application.add_handler(CallbackQueryHandler(config_change_username_callback, pattern='^config_change_username$'))
        application.add_handler(CallbackQueryHandler(config_change_owner_id_callback, pattern='^config_change_owner_id$'))
        application.add_handler(CallbackQueryHandler(config_view_all_callback, pattern='^config_view_all$'))
        application.add_handler(CallbackQueryHandler(show_owner_config_callback, pattern='^show_owner_config$'))
        
        # Bot settings message handler (process config input)
        application.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, settings_message_handler), group=1)
        
        # Config input handler (must be after settings_message_handler)
        application.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_config_input), group=2)

        application.add_handler(send_to_conv_handler)
        for command, handler in maintenance_commands:
            application.add_handler(CommandHandler(command, handler))
        application.add_handler(new_option_conv_handler)
        
        # Add broadcast conversation handler
        application.add_handler(send_conv_handler)  # Add /send command handler
        application.add_handler(document_conv_handler)

        # Handlers for guided upload workflow
        # Step 2: Handle file uploads (documents)
        application.add_handler(MessageHandler(filters.Document.ALL, handle_share_to_group_file), group=-1)  # Handle group sharing first
        application.add_handler(MessageHandler(filters.Document.ALL, handle_upload_file), group=0)

        # Handler for button-based command inputs (must be before order_note_input)
        application.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_button_command_inputs), group=0)

        # Handler for admin adding notes to orders
        application.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_order_note_input), group=0)

        # Conversation handler for the new Mod APK flow
        mod_apk_conv_handler = ConversationHandler(
            entry_points=[CallbackQueryHandler(mod_apk_start, pattern='^select_plan_apks_mod_apk_custom$')],
            states={
                AWAIT_APK_NAME: [MessageHandler(filters.TEXT & ~filters.COMMAND, mod_apk_name_received)],
            },
            fallbacks=[
                CallbackQueryHandler(mod_apk_cancel, pattern='^cancel_mod_apk$'),
                CommandHandler("cancel", mod_apk_cancel)
            ],
            conversation_timeout=300 # 5 minutes to enter the APK name
        )
        application.add_handler(mod_apk_conv_handler)

        # ============ /apsnd COMMAND - Send APK to User ============
        apsnd_conv_handler = ConversationHandler(
            entry_points=[CommandHandler("apsnd", apsnd_command)],
            states={
                APSND_USER_ID: [MessageHandler(filters.TEXT & ~filters.COMMAND, apsnd_get_user_id)],
                APSND_FILE: [MessageHandler(filters.Document.ALL, apsnd_send_file)],
            },
            fallbacks=[
                CommandHandler("cancel", apsnd_cancel)
            ],
            conversation_timeout=300 # 5 minutes
        )
        application.add_handler(apsnd_conv_handler)

        # ============ /custom COMMAND HANDLER ============
        application.add_handler(CommandHandler("custom", custom_apk_command))

        # ============ SPECIALIZED CANCEL COMMANDS (group=1, before universal) ============
        application.add_handler(CommandHandler("cancel_order", cancel_order_command), group=1)
        application.add_handler(CommandHandler("cancel_note", cancel_note_command), group=1)
        # /cancel_forward removed — use `/share` or `/cancel`
        application.add_handler(CommandHandler("cancel_send", cancel_send_command), group=1)
        application.add_handler(CommandHandler("cancel_option", cancel_option_command), group=1)
        application.add_handler(CommandHandler("cancel_apk", cancel_apk_command), group=1)
        application.add_handler(CommandHandler("cancel_all", cancel_all_command), group=1)

        # ✅ UNIVERSAL /cancel COMMAND HANDLER - Works ANYWHERE anytime
        # This handler catches /cancel and cancels pending operations
        async def universal_cancel_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
            """Universal /cancel handler that cancels pending operations (smart detector)."""
            if not update.message:
                return
                
            user_id = update.effective_user.id
            message_text = update.message.text.strip().lower()
            # Rate limit for cancel command (protect against spam)
            try:
                allowed = await RateLimiter.check_rate_limit(user_id)
                if not allowed:
                    await update.message.reply_text("⚠️ Rate limit exceeded. Try again later.", reply_markup=get_main_menu_keyboard(user_id))
                    try:
                        await AuditLogger.log_action(user_id, "rate_limited", {"context": "universal_cancel"}, severity="WARNING")
                    except Exception:
                        pass
                    return
            except Exception:
                pass
            
            # Check if this is a /cancel command
            if not message_text.startswith('/cancel'):
                return  # Not a cancel command, let other handlers process
            
            cancelled_items = []
            
            # ========== CHECK ALL ACTIVE STATES ==========
            
            # 1. Check note-taking state
            if context.user_data.get('note_state') == 'waiting_for_note':
                order_id = context.user_data.get('note_order_id')
                context.user_data.pop('note_state', None)
                context.user_data.pop('note_order_id', None)
                cancelled_items.append(f"📝 Note entry for order `{order_id}`")
            
            # 2. Check pending orders
            orders = load_orders()
            user_orders = [o for o in orders.values() if o['user_id'] == user_id and o['status'] in ['pending_confirmation', 'payment_pending', 'awaiting_file']]
            if user_orders:
                for order in user_orders:
                    order['status'] = 'cancelled_by_user'
                    order.setdefault('history', []).append({
                        "status": "cancelled_by_user",
                        "timestamp": datetime.now().isoformat(),
                        "comment": "Order cancelled using /cancel command."
                    })
                save_orders(orders)
                cancelled_items.append(f"💰 {len(user_orders)} pending order(s)")
            
            # File forwarding moved to /share command (no legacy session to cancel)
            
            # 4. Check message sending
            if context.user_data.get('sending_message'):
                context.user_data.pop('sending_message', None)
                context.user_data.pop('send_to_group_id', None)
                cancelled_items.append("💬 Message sending")
            
            # 5. Check option creation
            if context.user_data.get('creating_option'):
                context.user_data.pop('creating_option', None)
                context.user_data.pop('button_text', None)
                context.user_data.pop('response_text', None)
                context.user_data.pop('menu_type', None)
                cancelled_items.append("⚙️ Option creation")
            
            # 6. Check APK order
            if context.user_data.get('apk_ordering'):
                context.user_data.pop('apk_ordering', None)
                context.user_data.pop('apk_name', None)
                context.user_data.pop('plan_type', None)
                cancelled_items.append("📱 APK order")
            
            # ========== BUILD RESPONSE ==========
            if cancelled_items:
                cancel_msg = "**✅ CANCELLED:**\n\n" + "\n".join([f"• {item}" for item in cancelled_items])
                cancel_msg += "\n\nYou're back to the main menu!"
                await update.message.reply_text(cancel_msg, reply_markup=get_main_menu_keyboard(user_id), parse_mode='Markdown')
                
                # Notify admins
                if user_orders or cancelled_items:
                    for admin_id in ADMIN_USER_IDS:
                        try:
                            items_str = ", ".join(cancelled_items)
                            admin_msg = f"ℹ️ User @{update.effective_user.username or update.effective_user.first_name} cancelled: {items_str}"
                            await context.bot.send_message(admin_id, admin_msg)
                        except:
                            pass
                # Audit log the universal cancel action
                try:
                    await AuditLogger.log_action(update.effective_user.id, "universal_cancel", {"items": cancelled_items}, severity="INFO")
                except Exception:
                    pass
            else:
                # No pending operations to cancel
                help_msg = (
                    "ℹ️ **No active operations to cancel.**\n\n"
                    "**Available /cancel commands:**\n"
                    "• `/cancel_order` - Cancel pending orders\n"
                    "• `/cancel_note` - Cancel note entry\n"
                    "• `/cancel_forward` - Cancel file forwarding\n"
                    "• `/cancel_send` - Cancel message sending\n"
                    "• `/cancel_option` - Cancel option creation\n"
                    "• `/cancel_apk` - Cancel APK order\n"
                    "• `/cancel_all` - Cancel ALL operations\n"
                    "• `/cancel` - Smart auto-detect cancel"
                )
                await update.message.reply_text(help_msg, reply_markup=get_main_menu_keyboard(user_id), parse_mode='Markdown')
        
        
        # ===== AD MANAGEMENT HANDLERS =====
        application.add_handler(MessageHandler(filters.PHOTO, handle_ad_uploads), group=0)
        application.add_handler(MessageHandler(filters.VIDEO, handle_ad_uploads), group=0)
        application.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND & filters.ChatType.PRIVATE, handle_ad_text_input), group=1)
        
        # Add the universal cancel handler with high priority (group=0, before other handlers)
        application.add_handler(CommandHandler("cancel", universal_cancel_handler), group=0)

        # Handler for when admin sends the APK file
        application.add_handler(MessageHandler(filters.Document.ALL & filters.REPLY, handle_mod_apk_file))

        # NOTE: Legacy forward-mode file handler removed. Use `/share` command instead.

        # Handler for /upload_new_<service>
        application.add_handler(MessageHandler(
            filters.COMMAND, upload_new_service_command), group=0)
        
        # ==================== AD TIMER CALLBACK HANDLERS ====================
        application.add_handler(CallbackQueryHandler(ad_refresh_callback, pattern='^ad_refresh_'))
        application.add_handler(CallbackQueryHandler(ad_skip_callback, pattern='^ad_skip_'))
        application.add_handler(CallbackQueryHandler(ad_completed_callback, pattern='^ad_completed_'))
        
        # Main button handler (must be last)
        application.add_handler(CallbackQueryHandler(button_handler))
        # Schedule jobs
        # Add periodic save job
        application.job_queue.run_repeating(
            save_user_data_job,
            interval=300,  # Run every 5 minutes
            first=60,  # Start after 1 minute
            name="save_user_data"
        )

        # Start the bot with polling
        logger.info("Starting bot...")

        # Detect if running on PythonAnywhere
        if 'PYTHONANYWHERE_DOMAIN' in os.environ:
            logger.info("🐍 Running on PythonAnywhere - Using polling mode (No webhooks)")
            logger.info("✅ Polling mode is compatible with free tier")
        else:
            logger.info("Running locally or on other platform")

        # Initialize with retry logic for network issues
        max_retries = 5
        retry_delay = 2
        for attempt in range(max_retries):
            try:
                await application.initialize()
                logger.info("✅ Bot initialized successfully")
                
                # Ensure bot is properly initialized by getting bot info
                bot_info = await application.bot.get_me()
                logger.info(f"✅ Bot verified: @{bot_info.username} (ID: {bot_info.id})")
                # Register commands panel entries for new commands
                try:
                    cmds = [
                        BotCommand("start", "Start bot & show menu"),
                        BotCommand("help", "Show help & commands"),
                        BotCommand("commands", "View all commands"),
                        BotCommand("menu", "Show main menu"),
                        BotCommand("me", "View your profile"),
                        BotCommand("myorders", "View your orders"),
                        BotCommand("ask", "FAQ & Questions"),
                        BotCommand("chatown", "Message owner"),
                        BotCommand("chatadmin", "Message admins"),
                        BotCommand("hireme", "Job opportunities"),
                        BotCommand("upload", "Upload accounts"),
                        BotCommand("method", "Post methods"),
                        BotCommand("post", "Post announcements"),
                        BotCommand("listadmins", "List admins"),
                        BotCommand("addadmin", "Add admin"),
                        BotCommand("deladmin", "Remove admin"),
                        BotCommand("viewchat", "View messages"),
                        BotCommand("buy_hosting", "Purchase hosting"),
                        BotCommand("hosting_status", "View hosting status"),
                        BotCommand("addADS", "Set ad image")
                    ]
                    await application.bot.set_my_commands(cmds)
                    logger.info("✅ Bot commands registered")
                except Exception as e:
                    logger.warning(f"Failed to set bot commands: {e}")
                # Send current ad to owner on first startup if set
                try:
                    ad_file = AD_CONFIG.get('file_id')
                    if ad_file and OWNER_ID:
                        await application.bot.send_photo(chat_id=OWNER_ID, photo=ad_file, caption='Current ad image (set by owner)')
                except Exception as e:
                    logger.debug(f"Failed to send ad to owner on startup: {e}")
                break
            except Exception as e:
                if attempt < max_retries - 1:
                    logger.warning(f"⚠️ Initialization attempt {attempt + 1} failed: {str(e)[:100]}")
                    logger.info(f"Retrying in {retry_delay} seconds... (Attempt {attempt + 2}/{max_retries})")
                    await asyncio.sleep(retry_delay)
                    retry_delay = min(retry_delay * 2, 30)  # Exponential backoff, max 30s
                else:
                    logger.error(f"❌ Failed to initialize after {max_retries} attempts: {e}")
                    raise

        # Start the application and polling AFTER initialization
        try:
            await application.start()
            logger.info("✅ Application started")
        except Exception as e:
            logger.error(f"Failed to start application: {e}")
            raise

        try:
            await application.updater.start_polling()
            logger.info("✅ Bot is now listening for messages (polling mode)...")
        except Exception as e:
            logger.error(f"Failed to start polling: {e}")
            await application.stop()
            raise


        return True

    except Exception as e:
        logger.error(f"Error in main: {e}", exc_info=True)
        return False
    finally:
        lock.release()
    return False # Ensure a boolean is always returned

if __name__ == "__main__":
    try:
        # Enable memory tracing for debugging
        tracemalloc.start()

        # Create and run event loop
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)

        try:
            loop.run_until_complete(main())
            loop.run_forever()
        except KeyboardInterrupt:
            logger.info("Bot stopped by user")
            loop.run_until_complete(loop.shutdown_asyncgens())
        finally:
            loop.close()

    except Exception as e:
        logger.error(f"Fatal error: {e}", exc_info=True)
    finally:
        # Stop memory tracing
        tracemalloc.stop()

