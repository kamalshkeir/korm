package korm

import (
	"net/http"

	"github.com/kamalshkeir/aes"
	"github.com/kamalshkeir/argon"
	"github.com/kamalshkeir/ksmux"
	"github.com/kamalshkeir/lg"
)

var LoginView = func(c *ksmux.Context) {
	c.Html("admin/admin_login.html", nil)
}

type jsonErrorResp struct {
	Error string `json:"error"`
}

type jsonSuccessMsgResp struct {
	Success string `json:"success"`
}

type jsonSuccessBoolResp struct {
	Success bool `json:"success"`
}

type jsonSuccessErrorResp struct {
	Success bool   `json:"success"`
	Error   string `json:"error"`
}

var LoginPOSTView = func(c *ksmux.Context) {
	requestData := c.BodyJson()
	email := requestData["email"]
	passRequest := requestData["password"]

	data, err := Table("users").Database(defaultDB).Where("email = ?", email).One()
	if err != nil {
		c.Status(http.StatusUnauthorized).Json(jsonErrorResp{Error: err.Error()})
		return
	}
	if data["email"] == "" || data["email"] == nil {
		c.Status(http.StatusNotFound).Json(jsonErrorResp{Error: "User doesn not Exist"})
		return
	}
	if data["is_admin"] == int64(0) || data["is_admin"] == 0 || data["is_admin"] == false {
		c.Status(http.StatusForbidden).Json(jsonErrorResp{Error: "Not Allowed to access this page"})
		return
	}

	if passDB, ok := data["password"].(string); ok {
		if pp, ok := passRequest.(string); ok {
			if !argon.Match(passDB, pp) {
				c.Status(http.StatusForbidden).Json(jsonErrorResp{Error: "Wrong Password"})
				return
			} else {
				if uuid, ok := data["uuid"].(string); ok {
					uuid, err = aes.Encrypt(uuid)
					lg.CheckError(err)
					c.SetCookie("session", uuid)
					c.Json(jsonSuccessMsgResp{Success: "U Are Logged In"})
					return
				}
			}
		}
	}
}

var LogoutView = func(c *ksmux.Context) {
	c.DeleteCookie("session")
	c.Status(http.StatusTemporaryRedirect).Redirect("/")
}
