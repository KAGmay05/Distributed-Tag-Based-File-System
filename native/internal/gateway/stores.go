package gateway

import (
	"fmt"
	"net/url"
	"strings"

	"tagfs/internal/store"
)

// ParseStores lee la lista de stores de la configuración, con la forma
// nodo1=http://nodo1:8101,nodo2=http://nodo2:8101.
//
// Todos los gateways deben usar los mismos nombres, porque el anillo reparte los
// contenidos según el nombre de cada nodo. La dirección sí puede cambiar.
func ParseStores(list string) (map[string]contentStore, error) {
	clients, err := ParseStoreClients(list)
	if err != nil {
		return nil, err
	}
	stores := make(map[string]contentStore, len(clients))
	for name, c := range clients {
		stores[name] = c
	}
	return stores, nil
}

// ParseStoreClients lee la misma lista que ParseStores, pero devuelve los
// clientes con todas sus operaciones. La reparación los usa porque, además de
// leer y guardar, necesita pedir a cada store la lista de lo que tiene.
func ParseStoreClients(list string) (map[string]*store.Client, error) {
	stores := map[string]*store.Client{}
	for _, entry := range strings.Split(list, ",") {
		name, address, found := strings.Cut(strings.TrimSpace(entry), "=")
		if !found || name == "" {
			return nil, fmt.Errorf("se esperaba nombre=dirección y hay %q", entry)
		}
		if u, err := url.Parse(address); err != nil || u.Scheme != "http" || u.Host == "" {
			return nil, fmt.Errorf("la dirección de %s no es válida: %q", name, address)
		}
		if _, repeated := stores[name]; repeated {
			return nil, fmt.Errorf("el nodo %s está repetido", name)
		}
		stores[name] = store.NewClient(address)
	}
	return stores, nil
}
