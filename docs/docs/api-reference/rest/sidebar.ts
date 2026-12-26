import type { SidebarsConfig } from "@docusaurus/plugin-content-docs";

const sidebar: SidebarsConfig = {
  apisidebar: [
    {
      type: "doc",
      id: "api-reference/rest/inventory-storage-api",
    },
    {
      type: "category",
      label: "Stock",
      link: {
        type: "doc",
        id: "api-reference/rest/stock",
      },
      items: [
        {
          type: "doc",
          id: "api-reference/rest/receive-stock",
          label: "Acknowledge inbound stock for a SKU",
          className: "menu__list-item--deprecated api-method post",
        },
        {
          type: "doc",
          id: "api-reference/rest/stow-stock",
          label: "Stow received stock into a bin",
          className: "api-method post",
        },
        {
          type: "doc",
          id: "api-reference/rest/relocate-stock",
          label: "Move stock of one SKU between two bins of the same site",
          className: "api-method post",
        },
        {
          type: "doc",
          id: "api-reference/rest/get-relocation",
          label: "Read one relocation",
          className: "api-method get",
        },
      ],
    },
    {
      type: "category",
      label: "CountOverages",
      link: {
        type: "doc",
        id: "api-reference/rest/count-overages",
      },
      items: [
        {
          type: "doc",
          id: "api-reference/rest/list-count-overages",
          label: "List the surplus cycle counts found",
          className: "api-method get",
        },
        {
          type: "doc",
          id: "api-reference/rest/get-count-overage",
          label: "Read one count overage",
          className: "api-method get",
        },
        {
          type: "doc",
          id: "api-reference/rest/decide-count-overage",
          label: "Approve or reject a cycle-count overage",
          className: "api-method post",
        },
      ],
    },
    {
      type: "category",
      label: "CountTasks",
      link: {
        type: "doc",
        id: "api-reference/rest/count-tasks",
      },
      items: [
        {
          type: "doc",
          id: "api-reference/rest/set-count-policy",
          label: "Set the count policy of a site",
          className: "api-method put",
        },
        {
          type: "doc",
          id: "api-reference/rest/get-count-policy",
          label: "Read the count policy of a site",
          className: "api-method get",
        },
        {
          type: "doc",
          id: "api-reference/rest/list-count-tasks",
          label: "List count tasks",
          className: "api-method get",
        },
        {
          type: "doc",
          id: "api-reference/rest/raise-count-task",
          label: "Ask for a count of one bin",
          className: "api-method post",
        },
        {
          type: "doc",
          id: "api-reference/rest/get-count-task",
          label: "Read one count task",
          className: "api-method get",
        },
        {
          type: "doc",
          id: "api-reference/rest/record-count-observations",
          label: "Compare observed bin quantities with the ledger",
          className: "api-method post",
        },
      ],
    },
    {
      type: "category",
      label: "HeldStock",
      link: {
        type: "doc",
        id: "api-reference/rest/held-stock",
      },
      items: [
        {
          type: "doc",
          id: "api-reference/rest/list-held-stock",
          label: "List the units held out of usable stock",
          className: "api-method get",
        },
        {
          type: "doc",
          id: "api-reference/rest/get-held-unit",
          label: "Read one held unit",
          className: "api-method get",
        },
        {
          type: "doc",
          id: "api-reference/rest/decide-held-disposition",
          label: "Decide what happens to a held unit",
          className: "api-method post",
        },
      ],
    },
    {
      type: "category",
      label: "Containers",
      link: {
        type: "doc",
        id: "api-reference/rest/containers",
      },
      items: [
        {
          type: "doc",
          id: "api-reference/rest/get-container",
          label: "Read one container",
          className: "api-method get",
        },
        {
          type: "doc",
          id: "api-reference/rest/stow-container",
          label: "Stow a sealed case into a case bin",
          className: "api-method post",
        },
        {
          type: "doc",
          id: "api-reference/rest/break-case",
          label: "Break a sealed case into loose eaches",
          className: "api-method post",
        },
        {
          type: "doc",
          id: "api-reference/rest/list-bin-containers",
          label: "List the containers stowed in a bin",
          className: "api-method get",
        },
      ],
    },
    {
      type: "category",
      label: "Totes",
      link: {
        type: "doc",
        id: "api-reference/rest/totes",
      },
      items: [
        {
          type: "doc",
          id: "api-reference/rest/register-tote",
          label: "Register a tote by its license plate",
          className: "api-method put",
        },
        {
          type: "doc",
          id: "api-reference/rest/get-tote",
          label: "Read one tote and its contents",
          className: "api-method get",
        },
        {
          type: "doc",
          id: "api-reference/rest/fill-tote",
          label: "Fill a tote with loose eaches at its current bin",
          className: "api-method post",
        },
        {
          type: "doc",
          id: "api-reference/rest/stow-tote",
          label: "Stow a tote and all its contents into a bin",
          className: "api-method post",
        },
        {
          type: "doc",
          id: "api-reference/rest/list-bin-totes",
          label: "List the totes stowed in a bin",
          className: "api-method get",
        },
      ],
    },
    {
      type: "category",
      label: "Reservations",
      link: {
        type: "doc",
        id: "api-reference/rest/reservations",
      },
      items: [
        {
          type: "doc",
          id: "api-reference/rest/get-reservations-by-demand-ref",
          label: "Look up every reservation for a demand reference",
          className: "api-method get",
        },
        {
          type: "doc",
          id: "api-reference/rest/reserve-stock",
          label: "Create a revocable reservation against usable inventory",
          className: "api-method post",
        },
        {
          type: "doc",
          id: "api-reference/rest/revoke-reservation",
          label: "Revoke a reservation",
          className: "api-method delete",
        },
        {
          type: "doc",
          id: "api-reference/rest/confirm-pick",
          label: "Confirm a reservation's physical pick",
          className: "menu__list-item--deprecated api-method post",
        },
      ],
    },
    {
      type: "category",
      label: "Inventory",
      link: {
        type: "doc",
        id: "api-reference/rest/inventory",
      },
      items: [
        {
          type: "doc",
          id: "api-reference/rest/get-usable-inventory",
          label: "Get usable inventory for a SKU",
          className: "api-method get",
        },
      ],
    },
    {
      type: "category",
      label: "Bins",
      link: {
        type: "doc",
        id: "api-reference/rest/bins",
      },
      items: [
        {
          type: "doc",
          id: "api-reference/rest/register-bin",
          label: "Register a bin, or converge an existing bin to a capacity",
          className: "api-method put",
        },
        {
          type: "doc",
          id: "api-reference/rest/get-bin",
          label: "Get a bin's capacity and occupancy",
          className: "api-method get",
        },
        {
          type: "doc",
          id: "api-reference/rest/run-cycle-count",
          label: "Record a physical cycle count for a bin",
          className: "api-method post",
        },
      ],
    },
    {
      type: "category",
      label: "Health",
      link: {
        type: "doc",
        id: "api-reference/rest/health",
      },
      items: [
        {
          type: "doc",
          id: "api-reference/rest/get-healthz",
          label: "Liveness probe",
          className: "api-method get",
        },
        {
          type: "doc",
          id: "api-reference/rest/get-readyz",
          label: "Readiness probe",
          className: "api-method get",
        },
      ],
    },
    {
      type: "category",
      label: "Transfers",
      link: {
        type: "doc",
        id: "api-reference/rest/transfers",
      },
      items: [
        {
          type: "doc",
          id: "api-reference/rest/stage-transfer-receipt",
          label: "Stage a destination transfer receipt (count an arrival)",
          className: "api-method post",
        },
        {
          type: "doc",
          id: "api-reference/rest/stow-transfer-stock",
          label: "Stow a staged transfer receipt into destination bins",
          className: "api-method post",
        },
      ],
    },
    {
      type: "category",
      label: "Reports",
      link: {
        type: "doc",
        id: "api-reference/rest/reports",
      },
      items: [
        {
          type: "doc",
          id: "api-reference/rest/get-flow-accuracy-report",
          label: "Inventory Flow & Accuracy report (hourly)",
          className: "api-method get",
        },
        {
          type: "doc",
          id: "api-reference/rest/get-flow-accuracy-freshness",
          label: "Freshness lag of the flow-accuracy read model",
          className: "api-method get",
        },
      ],
    },
  ],
};

export default sidebar.apisidebar;
