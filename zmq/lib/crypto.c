/*
 * zmq.lib: Z85 and CURVE keys.
 */
#include "internal.h"

/** z85_encode(data) -> text; #data is a multiple of 4. */
int
lz85_encode(lua_State *L)
{
	size_t len;
	const char *data = luaL_checklstring(L, 1, &len);
	if (len % 4 != 0)
		return luaL_error(L, "zmq: z85_encode: the length must be a "
				  "multiple of 4");
	luaL_Buffer b;
	luaL_buffinit(L, &b);
	size_t out = len / 4 * 5 + 1;
	char *buf = malloc(out);
	if (buf == NULL)
		return luaL_error(L, "zmq: out of memory");
	zmq_z85_encode(buf, (const uint8_t *)data, len);
	luaL_addlstring(&b, buf, out - 1);
	free(buf);
	luaL_pushresult(&b);
	return 1;
}

/** z85_decode(text) -> data | nil, errno; #text is a multiple of 5. */
int
lz85_decode(lua_State *L)
{
	size_t len;
	const char *text = luaL_checklstring(L, 1, &len);
	if (len % 5 != 0)
		return luaL_error(L, "zmq: z85_decode: the length must be a "
				  "multiple of 5");
	size_t out = len / 5 * 4;
	uint8_t *buf = malloc(out + 1);
	if (buf == NULL)
		return luaL_error(L, "zmq: out of memory");
	if (zmq_z85_decode(buf, text) == NULL) {
		free(buf);
		return push_errno(L, EINVAL);
	}
	lua_pushlstring(L, (const char *)buf, out);
	free(buf);
	return 1;
}

/** curve_keypair() -> public, secret (Z85) | nil, errno */
int
lcurve_keypair(lua_State *L)
{
	char public_key[41], secret_key[41];
	if (zmq_curve_keypair(public_key, secret_key) != 0)
		return push_errno(L, zmq_errno());
	lua_pushlstring(L, public_key, 40);
	lua_pushlstring(L, secret_key, 40);
	return 2;
}

/** curve_public(secret) -> public (Z85) | nil, errno */
int
lcurve_public(lua_State *L)
{
	size_t len;
	const char *secret = luaL_checklstring(L, 1, &len);
	if (len != 40)
		return push_errno(L, EINVAL);
	char public_key[41];
	if (zmq_curve_public(public_key, secret) != 0)
		return push_errno(L, zmq_errno());
	lua_pushlstring(L, public_key, 40);
	return 1;
}
