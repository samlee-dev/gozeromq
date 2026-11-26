// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

package zmq4

import "github.com/samlee-dev/gozeromq/internal/base"

// ServerAuthNull makes the socket a NULL-mechanism server whose
// connections are checked by the ZAP handler for domain (see AuthStart).
func (soc *Socket) ServerAuthNull(domain string) error {
	if err := soc.setInt(base.ZMQ_PLAIN_SERVER, 0); err != nil {
		return err
	}
	return soc.setString(base.ZMQ_ZAP_DOMAIN, domain)
}

// ServerAuthPlain makes the socket a PLAIN server whose clients are
// authenticated by the ZAP handler for domain (see AuthStart and
// AuthPlainAdd).
func (soc *Socket) ServerAuthPlain(domain string) error {
	if err := soc.setInt(base.ZMQ_PLAIN_SERVER, 1); err != nil {
		return err
	}
	return soc.setString(base.ZMQ_ZAP_DOMAIN, domain)
}

// ServerAuthCurve makes the socket a CURVE server with the secret key
// secretKey (Z85 or 32 bytes), whose clients are authenticated by the ZAP
// handler for domain (see AuthStart and AuthCurveAdd).
func (soc *Socket) ServerAuthCurve(domain, secretKey string) error {
	if err := soc.setInt(base.ZMQ_CURVE_SERVER, 1); err != nil {
		return err
	}
	if err := soc.setString(base.ZMQ_CURVE_SECRETKEY, secretKey); err != nil {
		return err
	}
	return soc.setString(base.ZMQ_ZAP_DOMAIN, domain)
}

// ClientAuthPlain makes the socket a PLAIN client that authenticates with
// username and password.
func (soc *Socket) ClientAuthPlain(username, password string) error {
	if err := soc.setStringOrNull(base.ZMQ_PLAIN_USERNAME, username); err != nil {
		return err
	}
	return soc.setStringOrNull(base.ZMQ_PLAIN_PASSWORD, password)
}

// ClientAuthCurve makes the socket a CURVE client of the server whose
// public key is serverPublicKey, with its own key pair clientPublicKey,
// clientSecretKey (each Z85 or 32 bytes).
//
// As in pebbe/zmq4, an error when setting the secret key, the last step,
// is not reported.
func (soc *Socket) ClientAuthCurve(serverPublicKey, clientPublicKey, clientSecretKey string) error {
	if err := soc.setString(base.ZMQ_CURVE_SERVERKEY, serverPublicKey); err != nil {
		return err
	}
	if err := soc.setString(base.ZMQ_CURVE_PUBLICKEY, clientPublicKey); err != nil {
		return err
	}
	soc.setString(base.ZMQ_CURVE_SECRETKEY, clientSecretKey)
	return nil
}
