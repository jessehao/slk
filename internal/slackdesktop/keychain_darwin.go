//go:build darwin && cgo

package slackdesktop

// Replaces upstream slk's password_darwin.go. Upstream shells out to
// /usr/bin/security; answering "Always Allow" to that prompt adds the
// `security` tool to the item's access list, after which any process on the
// machine can read the Slack Safe Storage key through it. Here the binary asks
// the Security framework itself, so the access list only ever names this
// program, and the key never leaves this process.

/*
#cgo LDFLAGS: -framework CoreFoundation -framework Security
#include <stdlib.h>
#include <string.h>
#include <CoreFoundation/CoreFoundation.h>
#include <Security/Security.h>

static CFMutableDictionaryRef sw_query(const char *service) {
	CFMutableDictionaryRef q = CFDictionaryCreateMutable(NULL, 0, &kCFTypeDictionaryKeyCallBacks, &kCFTypeDictionaryValueCallBacks);
	CFStringRef svc = CFStringCreateWithCString(NULL, service, kCFStringEncodingUTF8);
	CFDictionarySetValue(q, kSecClass, kSecClassGenericPassword);
	CFDictionarySetValue(q, kSecAttrService, svc);
	CFRelease(svc);
	return q;
}

// sw_accounts writes the account names of every generic password with this
// service, joined by '\n', into *out (malloc'd). Reading attributes does not
// prompt.
static OSStatus sw_accounts(const char *service, char **out) {
	CFMutableDictionaryRef q = sw_query(service);
	CFDictionarySetValue(q, kSecReturnAttributes, kCFBooleanTrue);
	CFDictionarySetValue(q, kSecMatchLimit, kSecMatchLimitAll);
	CFTypeRef result = NULL;
	OSStatus st = SecItemCopyMatching(q, &result);
	CFRelease(q);
	*out = NULL;
	if (st != errSecSuccess) return st;
	CFMutableStringRef joined = CFStringCreateMutable(NULL, 0);
	if (CFGetTypeID(result) == CFArrayGetTypeID()) {
		CFArrayRef arr = (CFArrayRef)result;
		for (CFIndex i = 0; i < CFArrayGetCount(arr); i++) {
			CFDictionaryRef d = CFArrayGetValueAtIndex(arr, i);
			CFStringRef acct = CFDictionaryGetValue(d, kSecAttrAccount);
			if (acct == NULL || CFGetTypeID(acct) != CFStringGetTypeID()) continue;
			CFStringAppend(joined, acct);
			CFStringAppend(joined, CFSTR("\n"));
		}
	}
	CFRelease(result);
	CFIndex max = CFStringGetMaximumSizeForEncoding(CFStringGetLength(joined), kCFStringEncodingUTF8) + 1;
	*out = malloc(max);
	if (!CFStringGetCString(joined, *out, max, kCFStringEncodingUTF8)) (*out)[0] = 0;
	CFRelease(joined);
	return errSecSuccess;
}

// sw_password copies the secret of one item into *out (malloc'd, *outLen
// bytes). This is the call that makes macOS ask the user.
static OSStatus sw_password(const char *service, const char *account, char **out, int *outLen) {
	CFMutableDictionaryRef q = sw_query(service);
	if (account != NULL && account[0] != 0) {
		CFStringRef acct = CFStringCreateWithCString(NULL, account, kCFStringEncodingUTF8);
		CFDictionarySetValue(q, kSecAttrAccount, acct);
		CFRelease(acct);
	}
	CFDictionarySetValue(q, kSecReturnData, kCFBooleanTrue);
	CFDictionarySetValue(q, kSecMatchLimit, kSecMatchLimitOne);
	CFTypeRef result = NULL;
	OSStatus st = SecItemCopyMatching(q, &result);
	CFRelease(q);
	*out = NULL;
	*outLen = 0;
	if (st != errSecSuccess) return st;
	CFDataRef data = (CFDataRef)result;
	CFIndex n = CFDataGetLength(data);
	*out = malloc(n > 0 ? n : 1);
	memcpy(*out, CFDataGetBytePtr(data), n);
	*outLen = (int)n;
	CFRelease(result);
	return errSecSuccess;
}
*/
import "C"

import (
	"fmt"
	"strings"
	"unsafe"
)

const safeStorageService = "Slack Safe Storage"

// Status codes from Security/SecBase.h.
const (
	errSecItemNotFound          = -25300
	errSecUserCanceled          = -128
	errSecAuthFailed            = -25293
	errSecInteractionNotAllowed = -25308
)

// keyringPasswords returns every distinct Slack Safe Storage key, the one
// matching the installed build (App Store or direct download) first.
func keyringPasswords() ([][]byte, error) {
	accounts := orderAccountsForProfile(keychainAccounts(safeStorageService), sandboxedProfile())
	if len(accounts) == 0 {
		accounts = []string{""}
	}
	var out [][]byte
	seen := map[string]bool{}
	var lastErr error
	for _, acct := range accounts {
		pw, err := keychainPassword(safeStorageService, acct)
		if err != nil {
			lastErr = err
			continue
		}
		if len(pw) == 0 || seen[string(pw)] {
			continue
		}
		seen[string(pw)] = true
		out = append(out, pw)
	}
	if len(out) == 0 {
		if lastErr != nil {
			return nil, lastErr
		}
		return nil, ErrSecretNotFound
	}
	return out, nil
}

func keychainAccounts(service string) []string {
	cs := C.CString(service)
	defer C.free(unsafe.Pointer(cs))
	var out *C.char
	if st := C.sw_accounts(cs, &out); st != 0 || out == nil {
		return nil
	}
	defer C.free(unsafe.Pointer(out))
	var accounts []string
	for _, a := range strings.Split(C.GoString(out), "\n") {
		if a != "" {
			accounts = append(accounts, a)
		}
	}
	return accounts
}

func keychainPassword(service, account string) ([]byte, error) {
	cs := C.CString(service)
	defer C.free(unsafe.Pointer(cs))
	ca := C.CString(account)
	defer C.free(unsafe.Pointer(ca))
	var out *C.char
	var n C.int
	st := C.sw_password(cs, ca, &out, &n)
	switch st {
	case 0:
	case errSecItemNotFound:
		return nil, ErrSecretNotFound
	case errSecUserCanceled, errSecAuthFailed:
		return nil, fmt.Errorf("%w: access to %q was denied", ErrKeyringLocked, service)
	case errSecInteractionNotAllowed:
		return nil, fmt.Errorf("%w: macOS could not show the access prompt (no GUI session?)", ErrKeyringLocked)
	default:
		return nil, fmt.Errorf("keychain lookup of %q failed: OSStatus %d", service, int(st))
	}
	defer C.free(unsafe.Pointer(out))
	buf := C.GoBytes(unsafe.Pointer(out), n)
	// Wipe the C copy before freeing it.
	C.memset(unsafe.Pointer(out), 0, C.size_t(n))
	return buf, nil
}

// sandboxedProfile reports whether the installed Slack is the App Store build,
// whose Safe Storage item carries "App Store" in its account name.
func sandboxedProfile() bool {
	dir, err := ConfigDir()
	if err != nil {
		return false
	}
	return strings.Contains(dir, "/Library/Containers/")
}

func orderAccountsForProfile(accounts []string, sandboxed bool) []string {
	match := make([]string, 0, len(accounts))
	rest := make([]string, 0, len(accounts))
	for _, a := range accounts {
		if strings.Contains(a, "App Store") == sandboxed {
			match = append(match, a)
		} else {
			rest = append(rest, a)
		}
	}
	return append(match, rest...)
}
